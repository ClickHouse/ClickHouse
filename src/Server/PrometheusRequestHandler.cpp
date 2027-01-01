#include <Server/PrometheusRequestHandler.h>

#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadBuffer.h>
#include <Server/HTTP/HTTPResponseHelpers.h>
#include <Server/HTTP/WriteBufferFromHTTPServerResponse.h>
#include <Server/HTTP/exceptionCodeToHTTPStatus.h>
#include <Server/HTTP/sendExceptionToHTTPClient.h>
#include <Server/HTTPHandler.h>
#include <Server/IServer.h>
#include <Server/PrometheusMetricsWriter.h>
#include <base/scope_guard.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/MessageHeader.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <Common/FailPoint.h>
#include <Common/logger_useful.h>
#include <Common/maskSensitiveQueryParameters.h>
#include <Common/SensitiveDataMasker.h>
#include <Common/setThreadName.h>
#include <vector>

#include "config.h"

#include <Access/Common/AccessFlags.h>
#include <Access/Credentials.h>
#include <Common/CurrentThread.h>
#include <Common/StringUtils.h>
#include <Common/QueryScope.h>
#include <IO/SnappyBasicReadBuffer.h>
#include <IO/SnappyBasicWriteBuffer.h>
#include <IO/ZstdInflatingReadBuffer.h>
#include <IO/Protobuf/ProtobufZeroCopyInputStreamFromReadBuffer.h>
#include <IO/Protobuf/ProtobufZeroCopyOutputStreamFromWriteBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Session.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/authenticateUserByHTTP.h>
#include <Server/HTTP/checkHTTPHeader.h>
#include <Server/HTTP/setReadOnlyIfHTTPMethodIdempotent.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Core/Settings.h>
#include <Core/QualifiedTableName.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/PrometheusRemoteReadProtocol.h>
#include <Storages/TimeSeries/PrometheusRemoteWriteProtocol.h>
#include <Storages/TimeSeries/PrometheusHTTPProtocolAPI.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getSupportedFeatures.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>

#if USE_PROMETHEUS_PROTOBUFS
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <google/protobuf/arena.h>
#include <prompb/io/prometheus/write/v2/types.pb.h>
#endif


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_http_compression;
    extern const SettingsUInt64 http_response_buffer_size;
    extern const SettingsInt64 http_zlib_compression_level;
    extern const SettingsString log_comment;
}

namespace FailPoints
{
    extern const char prometheus_handler_finalize_throw[];
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_WRITE_TO_OSTREAM;
    extern const int FAULT_INJECTED;
    extern const int INCOMPATIBLE_SCHEMA;
    extern const int SUPPORT_IS_DISABLED;
    extern const int NOT_IMPLEMENTED;
    extern const int PROMETHEUS_REMOTE_WRITE_TIMEOUT;
    extern const int SNAPPY_UNCOMPRESS_FAILED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNSUPPORTED_MEDIA_TYPE;
    extern const int ZSTD_DECODER_FAILED;
}

namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsBool prometheus_remote_write_dynamic_routing_enabled;
}

namespace
{
    /// Reports a request target which `Poco::URI` can't parse (e.g. because of a malformed percent-escape) as a bad request.
    /// The message of `Poco::URISyntaxException` isn't included: it can quote a part of the query string, and the query string
    /// can contain credentials (the `user` and `password` parameters), while the exception is written to the server log.
    [[noreturn]] void throwInvalidRequestURI(const HTTPServerRequest & request)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid request URI '{}'", maskSensitiveQueryParametersInURI(request.getURI()));
    }

#if USE_PROMETHEUS_PROTOBUFS
    /// Returns the fixed path segments that must follow the `/{database}/{table}` prefix
    /// for the endpoint that this handler serves with dynamic routing:
    ///   - `remote_write`      -> `/{database}/{table}/write`
    ///   - `prometheus_api_v1` -> `/{database}/{table}/api/v1/write`
    /// Dynamic routing is only supported for these two handler types (and, for `prometheus_api_v1`,
    /// only for the remote-write endpoint).
    std::vector<String> getDynamicRoutingPathSuffix(const PrometheusRequestHandlerConfig & config)
    {
        switch (config.type)
        {
            case PrometheusRequestHandlerConfig::Type::Write:
                return {"write"};
            case PrometheusRequestHandlerConfig::Type::APIv1:
                return {"api", "v1", "write"};
            default:
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "URL path routing is supported only for Prometheus remote-write handlers");
        }
    }

    /// Returns the raw (still percent-encoded) path of a request target. The target is normally in
    /// origin-form (`/path?query`), but a proxy may send it in absolute-form (`http://host/path?query`).
    /// The query and the fragment are cut off first, so a URL passed as the value of a query parameter
    /// (e.g. `?query_id=https://host/db/table/write`) can't be taken for the authority of the target.
    std::string_view getRawPath(std::string_view uri)
    {
        uri = uri.substr(0, uri.find_first_of("?#"));

        /// Origin-form.
        if (uri.empty() || uri.starts_with('/'))
            return uri;

        /// Absolute-form: the path follows the authority, which follows the scheme at the beginning of the target.
        size_t scheme_end = uri.find("://");
        if (scheme_end == std::string_view::npos)
            return uri;
        size_t authority_end = uri.find('/', scheme_end + 3);
        if (authority_end == std::string_view::npos)
            return {};
        return uri.substr(authority_end);
    }

    /// Splits a raw path into segments and only then percent-decodes each segment separately.
    /// Decoding the whole path first (as `Poco::URI` does) would be wrong here for two reasons:
    /// a `%2F` inside a table name would turn into a segment separator, making a `TimeSeries` table such as
    /// `` default.`a/b` `` unreachable; and `Poco::URI::getPathSegments` silently drops empty segments, so
    /// malformed paths with doubled slashes would slip through the exact-shape check below.
    std::vector<String> splitAndDecodeRawPathSegments(std::string_view raw_path)
    {
        std::vector<String> segments;

        /// A well-formed request path is absolute, so it starts with `/`; that leading separator does not
        /// introduce an empty first segment. Anything else is left as is and fails the shape check.
        size_t pos = raw_path.starts_with('/') ? 1 : 0;

        while (true)
        {
            size_t next = raw_path.find('/', pos);
            std::string_view encoded = raw_path.substr(pos, (next == std::string_view::npos) ? std::string_view::npos : next - pos);

            String segment;
            try
            {
                Poco::URI::decode(encoded, segment);
            }
            catch (const Poco::URISyntaxException & e)
            {
                /// A malformed percent-escape is a client mistake, so it must be reported as a bad request (HTTP 400)
                /// rather than a server failure: remote-write senders keep retrying requests that fail with HTTP 5xx.
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "URL path '{}' contains an invalid percent-encoded segment: {}",
                    raw_path, e.message());
            }
            segments.push_back(std::move(segment));

            if (next == std::string_view::npos)
                break;
            pos = next + 1;
        }

        return segments;
    }

    QualifiedTableName resolveTableNameFromRequest(
        const PrometheusRequestHandlerConfig & config,
        const HTTPServerRequest & request)
    {
        if (!config.enable_table_name_url_routing)
            return config.time_series_table_name;

        /// The dynamic routing contract requires the request path to be exactly `/{database}/{table}/<suffix>`,
        /// so that the first two segments unambiguously identify the target table. Validate the shape (and the
        /// trailing suffix) instead of blindly using the first two segments: otherwise a fixed-table URL such as
        /// `/prometheus/api/v1/write` (from a legacy `<url_prefix>/prometheus/api/v1</url_prefix>` handler that
        /// enabled routing by mistake) would be silently reinterpreted as `database = "prometheus", table = "api"`.
        const auto expected_suffix = getDynamicRoutingPathSuffix(config);

        const auto raw_path = getRawPath(request.getURI());
        const auto path_segments = splitAndDecodeRawPathSegments(raw_path);

        bool shape_matches = (path_segments.size() == expected_suffix.size() + 2);
        for (size_t i = 0; shape_matches && (i < expected_suffix.size()); ++i)
            shape_matches = (path_segments[i + 2] == expected_suffix[i]);

        if (!shape_matches)
        {
            String expected_path = "/{database}/{table}";
            for (const auto & segment : expected_suffix)
                expected_path += "/" + segment;
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "URL path '{}' does not match the expected dynamic routing shape '{}'",
                raw_path, expected_path);
        }

        const String & database = path_segments[0];
        const String & table = path_segments[1];
        if (database.empty() || table.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "URL path '{}' does not contain a database and a table name",
                raw_path);

        return QualifiedTableName{database, table};
    }
#endif

/// Writes an error of the Prometheus HTTP API in its JSON format.
void writePrometheusError(WriteBuffer & out, std::string_view error_type, std::string_view message)
{
    writeString(R"({"status":"error","errorType":")", out);
    writeString(error_type, out);
    writeString(R"(","error":)", out);
    writeJSONString(message, out, getDefaultFormatSettings());
    writeChar('}', out);
}

}

/// Base implementation of a prometheus protocol.
class PrometheusRequestHandler::Impl
{
public:
    explicit Impl(PrometheusRequestHandler & parent) : parent_ref(parent) {}
    virtual ~Impl() = default;
    virtual void beforeHandlingRequest(HTTPServerRequest & /* request */) {}
    virtual bool isSettingLikeParameter(const String & /* name */) { return false; }

    /// Whether a URI parameter carries a PromQL expression. Such parameters are hidden in the request URI recorded in spans,
    /// because `query_masking_rules` are not applied to it.
    [[nodiscard]] virtual bool isQueryTextParameter(const String & /* name */) const { return false; }
    virtual void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response) = 0;
    virtual void onException() {}
    [[nodiscard]] virtual bool sendsJSONErrors() const { return false; }

protected:
    PrometheusRequestHandler & parent() { return parent_ref; }
    IServer & server() { return parent().server; }
    const PrometheusRequestHandlerConfig & config() { return parent().config; }
    PrometheusMetricsWriter & metrics_writer() { return *parent().metrics_writer; }
    LoggerPtr log() { return parent().log; }

    /// Returns the buffer for the response body: the compressing one if the query API enabled compression.
    WriteBuffer & getOutputStream(HTTPServerResponse & response)
    {
        if (parent().compressed_write_buffer)
            return *parent().compressed_write_buffer;
        return parent().getOutputStream(response);
    }

private:
    PrometheusRequestHandler & parent_ref;
};


/// Implementation of the exposing metrics protocol.
class PrometheusRequestHandler::MetricsImpl : public Impl
{
public:
    explicit MetricsImpl(PrometheusRequestHandler & parent) : Impl(parent) {}

    void beforeHandlingRequest(HTTPServerRequest & request) override
    {
        LOG_DEBUG(log(), "Handling metrics request from {}", request.get("User-Agent", ""));
        chassert(config().type == PrometheusRequestHandlerConfig::Type::Metrics);
    }

    void handleRequest(HTTPServerRequest & /* request */, HTTPServerResponse & response) override
    {
        response.setContentType("text/plain; version=0.0.4; charset=UTF-8");
        auto & out = getOutputStream(response);

        if (config().expose_info)
            metrics_writer().writeInfo(out);

        if (config().expose_events)
            metrics_writer().writeEvents(out);

        if (config().expose_metrics)
            metrics_writer().writeMetrics(out);

        if (config().expose_asynchronous_metrics)
            metrics_writer().writeAsynchronousMetrics(out, parent().async_metrics);

        if (config().expose_errors)
            metrics_writer().writeErrors(out);

        if (config().expose_histograms)
            metrics_writer().writeHistogramMetrics(out);

        if (config().expose_dimensional_metrics)
            metrics_writer().writeDimensionalMetrics(out);
    }
};


/// Base implementation of a protocol with Context and authentication.
class PrometheusRequestHandler::ImplWithContext : public Impl
{
public:
    explicit ImplWithContext(PrometheusRequestHandler & parent) : Impl(parent), default_settings(server().context()->getSettingsRef()) { }

    virtual void handlingRequestWithContext(HTTPServerRequest & request, HTTPServerResponse & response) = 0;

    /// When true, `handleRequest` parses `application/x-www-form-urlencoded` (and multipart) bodies for POST/PUT.
    /// Must stay false for Write/Read so the raw body stream stays available for protobuf.
    [[nodiscard]] virtual bool shouldParseFormFromRequestBody(const HTTPServerRequest & /* request */) const { return false; }

protected:
    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response) override
    {
        SCOPE_EXIT({
            request_credentials.reset();
            context.reset();
            session.reset();
            params.reset();
        });

        const auto & method = request.getMethod();
        try
        {
            if (shouldParseFormFromRequestBody(request)
                && (method == Poco::Net::HTTPRequest::HTTP_POST || method == Poco::Net::HTTPRequest::HTTP_PUT))
                params = std::make_unique<HTMLForm>(default_settings, request, *request.getStream());
            else
                params = std::make_unique<HTMLForm>(default_settings, request);
        }
        catch (const Poco::URISyntaxException &)
        {
            /// `Poco::URI` percent-decodes the path and the query, so a malformed percent-escape in the request target
            /// gets here. It's a client mistake, so it must be reported as a bad request (HTTP 400) rather than
            /// a server failure: remote-write senders keep retrying requests that fail with HTTP 5xx.
            throwInvalidRequestURI(request);
        }
        parent().send_stacktrace = config().is_stacktrace_enabled && params->getParsed<bool>("stacktrace", false);

        if (!authenticateUserAndMakeContext(request, response))
            return; /// The user is not authenticated yet, and the HTTP_UNAUTHORIZED response is sent with the "WWW-Authenticate" header,
                    /// and `request_credentials` must be preserved until the next request or until any exception.

        /// Without a client trace, the user's and the request's settings decide whether to trace the request.
        if (!parent().thread_trace_context)
            parent().thread_trace_context = parent().startTracing(request, context);

        /// Apply `http_response_buffer_size` for the output buffer (0 means use the default).
        auto buffer_size = context->getSettingsRef()[Setting::http_response_buffer_size].value;
        if (buffer_size == 0)
            buffer_size = DBMS_DEFAULT_BUFFER_SIZE;
        parent().http_response_buffer_size = buffer_size;

        /// Initialize query scope.
        QueryScope query_scope;
        if (context)
            query_scope = QueryScope::create(context);

        handlingRequestWithContext(request, response);
    }

    bool authenticateUserAndMakeContext(HTTPServerRequest & request, HTTPServerResponse & response)
    {
        session = std::make_unique<Session>(server().context(), ClientInfo::Interface::PROMETHEUS, request.isSecure());

        session->getClientTraceContext() = parent().client_trace_context;

        if (!authenticateUser(request, response))
            return false;

        makeContext(request);
        return true;
    }

    bool authenticateUser(HTTPServerRequest & request, HTTPServerResponse & response)
    {
        return authenticateUserByHTTP(request, *params, response, *session, request_credentials, config().connection_config, server().context(), log());
    }

    bool isSettingLikeParameter(const String & name) override
    {
        /// Empty parameter appears when URL like ?&a=b or a=b&&c=d. Just skip them for user's convenience.
        if (name.empty())
            return false;

        /// Some parameters (default_format, everything used in the code above) do not belong to the
        /// Settings class.
        static const NameSet reserved_param_names{"user", "password", "quota_key", "stacktrace", "role", "query_id", "database", "table"};
        return !reserved_param_names.contains(name);
    }

    /// Returns the settings which the handler derives from its own parameters.
    [[nodiscard]] virtual SettingsChanges getSettingsFromParams() const { return {}; }

    void makeContext(HTTPServerRequest & request)
    {
        /// Pass a copy, because without a session context `makeQueryContext()` drops the session's client info.
        context = session->makeQueryContext(ClientInfo{session->getClientInfo()});

        /// Anything else beside HTTP POST should be readonly queries.
        setReadOnlyIfHTTPMethodIdempotent(context, request.getMethod());

        auto roles = params->getAll("role");
        if (!roles.empty())
            context->setCurrentRoles(roles);

        SettingsChanges settings_changes;
        for (const auto & [key, value] : *params)
        {
            if (isSettingLikeParameter(key))
            {
                /// This query parameter should be considered as a ClickHouse setting.
                settings_changes.push_back({key, value});
            }
        }

        context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
        context->applySettingsChanges(settings_changes);

        /// Applied last and even when unchanged, so neither the request nor a Distributed table's settings override them.
        const SettingsChanges derived_changes = getSettingsFromParams();
        context->checkSettingsConstraints(derived_changes, SettingSource::QUERY);
        context->applySettingsChanges(derived_changes);

        /// Set the query id supplied by the user, if any, and also update the OpenTelemetry fields.
        String query_id = params->get("query_id", request.get("X-ClickHouse-Query-Id", ""));

        /// Sanitize query_id: remove ASCII control characters to prevent CRLF injection
        /// into HTTP response headers (the query_id is reflected in X-ClickHouse-Query-Id).
        std::erase_if(query_id, [](unsigned char c) { return isControlASCII(c) || c == 0x7F; });

        context->setCurrentQueryId(query_id);
    }

    /// Resolves the time series table for the current request. Each of the database and table names comes
    /// either from the configuration or from the URL query parameter 'database' and 'table'.
    /// A query parameter can't override a value set in the configuration.
    /// If the database isn't set, the table name is treated as a possibly-qualified  `database.table` name,
    /// and if the table name is not a qualified name then the database name falls back to "default".
    StorageID getTimeSeriesTableID()
    {
        QualifiedTableName full_name;
        full_name.database = config().time_series_table_name.database;
        full_name.table = config().time_series_table_name.table;

        if (params->has("database"))
        {
            if (!full_name.database.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The database is set in the configuration of this prometheus handler and cannot be overridden by the 'database' query parameter");
            full_name.database = params->get("database");
        }

        if (params->has("table"))
        {
            if (!full_name.table.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The table is set in the configuration of this prometheus handler and cannot be overridden by the 'table' query parameter");
            full_name.table = params->get("table");
        }

        if (full_name.table.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The time series table name is not set; specify it in the configuration or in the 'table' query parameter");

        if (full_name.database.empty())
        {
            full_name = QualifiedTableName::parseFromString(full_name.table);
            if (full_name.database.empty())
                full_name.database = "default";
        }

        return StorageID{full_name};
    }

    /// URL path routing is supported only for remote write, so a `prometheus_api_v1` handler with
    /// `enable_table_name_url_routing` is write-only. The check is done after authentication,
    /// so an unauthenticated request gets the normal authentication response.
    void rejectURLPathRoutingForNonWriteEndpoint()
    {
        if (config().enable_table_name_url_routing)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "URL path routing for prometheus_api_v1 is supported only for remote write");
    }

    [[nodiscard]] bool isTimeSeriesTableNameSetFromRequest() const
    {
        return params->has("database") || params->has("table");
    }

    void onException() override
    {
        // So that the next requests on the connection have to always start afresh in case of exceptions.
        request_credentials.reset();
    }

    const Settings & default_settings;
    std::unique_ptr<HTMLForm> params;
    std::unique_ptr<Session> session;
    std::unique_ptr<Credentials> request_credentials;
    ContextMutablePtr context;
};


/// Implementation of the remote-write protocol.
class PrometheusRequestHandler::WriteImpl : public ImplWithContext
{
public:
    using ImplWithContext::ImplWithContext;

    void beforeHandlingRequest(HTTPServerRequest & request) override
    {
        LOG_DEBUG(log(), "Handling remote write request from {}", request.get("User-Agent", ""));
        chassert(config().type == PrometheusRequestHandlerConfig::Type::Write
            || config().type == PrometheusRequestHandlerConfig::Type::APIv1);
    }

    void handlingRequestWithContext(HTTPServerRequest & request, HTTPServerResponse & response) override
    {
#if USE_PROMETHEUS_PROTOBUFS
        /// Unsupported content types and encodings get 415 Unsupported Media Type.
        const ProtocolVersion protocol_version = getProtocolVersion(request);

        /// The remote-write 1.0 spec mandates snappy, but some senders can also compress with zstd.
        const String content_encoding = request.get("Content-Encoding", "");
        std::unique_ptr<ReadBuffer> decompressing_buf;
        if (content_encoding == "snappy")
            decompressing_buf = std::make_unique<SnappyBasicReadBuffer>(wrapReadBufferPointer(request.getStream()));
        else if (content_encoding == "zstd")
            decompressing_buf = std::make_unique<ZstdInflatingReadBuffer>(wrapReadBufferPointer(request.getStream()));
        else
            throw Exception(ErrorCodes::UNSUPPORTED_MEDIA_TYPE,
                "HTTP header Content-Encoding has unsupported value '{}' (must be 'snappy' or 'zstd')", content_encoding);

        /// Resolve and validate the target table before parsing the request body, so that requests targeting a
        /// missing or non-`TimeSeries` table (or, with dynamic routing, a table that does not opt into it) are
        /// rejected without first decompressing and materializing the whole protobuf payload.
        const bool is_url_path_dynamic_routing = config().enable_table_name_url_routing;
        if (is_url_path_dynamic_routing && isTimeSeriesTableNameSetFromRequest())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "URL path routing cannot be combined with the 'database' or 'table' query parameters");

        auto table_id = is_url_path_dynamic_routing
            ? StorageID{resolveTableNameFromRequest(config(), request)}
            : getTimeSeriesTableID();

        /// With dynamic routing, check the `INSERT` privilege before looking the table up in the catalog. Neither
        /// `DatabaseCatalog::getTable` nor reading the storage settings enforces RBAC, and the synthetic `INSERT` executed
        /// later would check it too late: an unauthorized caller could otherwise probe arbitrary table names and tell
        /// `UNKNOWN_TABLE`, a wrong engine or a disabled opt-in setting apart from `ACCESS_DENIED`.
        /// Only the columns every remote-write request inserts are checked (a table opted into dynamic routing is of a version
        /// whose samples column is `samples`), so grants on these columns are enough, like for the `INSERT` itself.
        /// A handler with a fixed table doesn't need this check: the `INSERT` checks the columns it writes.
        if (is_url_path_dynamic_routing)
        {
            context->checkAccess(
                AccessType::INSERT,
                table_id,
                Strings{TimeSeriesColumnNames::MetricName, TimeSeriesColumnNames::Tags, TimeSeriesColumnNames::Samples});
        }

        auto table = DatabaseCatalog::instance().getTable(table_id, context);
        auto time_series_storage = storagePtrToTimeSeries(table);
        if (is_url_path_dynamic_routing)
        {
            const auto & time_series_settings = time_series_storage->getStorageSettings();
            if (!(*time_series_settings)[TimeSeriesSetting::prometheus_remote_write_dynamic_routing_enabled])
            {
                /// A 4xx status: a remote-write sender resends a request answered with 5xx for ever,
                /// but a table which doesn't opt in is a permanent configuration mistake.
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Prometheus remote write dynamic routing is disabled for TimeSeries table {}",
                    time_series_storage->getStorageID().getNameForLogs());
            }
        }
        PrometheusRemoteWriteProtocol protocol{time_series_storage, context};

        Counts counts;
        try
        {
            switch (protocol_version)
            {
                case ProtocolVersion::V1:
                    writeV1(protocol, std::move(decompressing_buf));
                    break;
                case ProtocolVersion::V2:
                    counts = writeV2(protocol, std::move(decompressing_buf), response);
                    break;
            }
        }
        catch (const Exception & e)
        {
            /// A sender drops a batch answered with 408, so a timed-out write gets a 503, which it retries.
            if (e.code() == ErrorCodes::TIMEOUT_EXCEEDED)
                throw Exception(ErrorCodes::PROMETHEUS_REMOTE_WRITE_TIMEOUT, "{}", e.message());
            throw;
        }

        /// A 204 would hide dropped exemplars or histograms from senders that check only the HTTP status.
        /// Keep the counts from `writeV2` so the sender knows how much of the request succeeded.
        if (counts.dropped_histograms || counts.dropped_exemplars)
        {
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
            auto & out = getOutputStream(response);
            if (counts.dropped_histograms)
            {
                writeString(
                    fmt::format(
                        "Dropped {} native histogram samples: the `TimeSeries` table stores no histograms because its version is older than {}\n",
                        counts.dropped_histograms,
                        TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS),
                    out);
            }
            if (counts.dropped_exemplars)
                writeString(fmt::format("Dropped {} exemplars: a `TimeSeries` table stores no exemplars\n", counts.dropped_exemplars), out);
            return;
        }

        response.setStatusAndReason(Poco::Net::HTTPResponse::HTTPStatus::HTTP_NO_CONTENT, Poco::Net::HTTPResponse::HTTP_REASON_NO_CONTENT);
        response.setChunkedTransferEncoding(false);

#else
        UNUSED(request, response);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Prometheus remote write protocol is disabled");
#endif
    }

#if USE_PROMETHEUS_PROTOBUFS
private:
    using Counts = PrometheusRemoteWriteProtocol::Counts;

    enum class ProtocolVersion
    {
        V1,
        V2,
    };

    static ProtocolVersion getProtocolVersion(const HTTPServerRequest & request)
    {
        const String content_type = request.get("Content-Type", "");
        String media_type;
        Poco::Net::NameValueCollection parameters;
        Poco::Net::MessageHeader::splitParameters(content_type, media_type, parameters);

        if (media_type == "application/x-protobuf")
        {
            if (!parameters.has("proto"))
                return ProtocolVersion::V1;
            const String & proto = parameters["proto"];
            if (proto == "prometheus.WriteRequest")
                return ProtocolVersion::V1;
            if (proto == "io.prometheus.write.v2.Request")
                return ProtocolVersion::V2;
        }

        throw Exception(ErrorCodes::UNSUPPORTED_MEDIA_TYPE,
            "HTTP header Content-Type has unsupported value '{}' (must be 'application/x-protobuf', "
            "'application/x-protobuf;proto=prometheus.WriteRequest', or "
            "'application/x-protobuf;proto=io.prometheus.write.v2.Request')", content_type);
    }

    template <typename Message>
    static const Message & parseRequest(std::unique_ptr<ReadBuffer> body, google::protobuf::Arena & arena, std::string_view message_name)
    {
        auto * write_request = google::protobuf::Arena::Create<Message>(&arena);
        ProtobufZeroCopyInputStreamFromReadBuffer zero_copy_input_stream{std::move(body)};

        try
        {
            if (!write_request->ParsePartialFromZeroCopyStream(&zero_copy_input_stream))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse the request body as a message `{}`", message_name);
        }
        catch (const Exception & e)
        {
            /// A body this server cannot decode is the sender's to fix, and a sender resends a 5xx for ever.
            /// The decoders' own codes also cover reading stored files, so only this request retags them.
            if (e.code() == ErrorCodes::SNAPPY_UNCOMPRESS_FAILED || e.code() == ErrorCodes::ZSTD_DECODER_FAILED)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot decode the request body: {}", e.message());
            throw;
        }

        return *write_request;
    }

    /// The two messages have no field in common, so a message of the other version parses as unknown fields only.
    [[noreturn]] static void throwNotMessage(std::string_view message_name)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The request body is not a message `{}`: it has only fields this message doesn't have. "
            "The parameter `proto` of the HTTP header Content-Type must name the message of the request", message_name);
    }

    static void setWrittenCounts(HTTPServerResponse & response, const Counts & counts)
    {
        response.set("X-Prometheus-Remote-Write-Samples-Written", toString(counts.samples));
        response.set("X-Prometheus-Remote-Write-Histograms-Written", toString(counts.histograms));
        /// A `TimeSeries` table stores no exemplars.
        response.set("X-Prometheus-Remote-Write-Exemplars-Written", "0");
    }

    static void writeV1(PrometheusRemoteWriteProtocol & protocol, std::unique_ptr<ReadBuffer> body)
    {
        google::protobuf::Arena arena;
        const auto & write_request = parseRequest<prometheus::WriteRequest>(std::move(body), arena, "prometheus.WriteRequest");
        if (write_request.timeseries().empty() && write_request.metadata().empty() && write_request.unknown_fields().field_count())
            throwNotMessage("prometheus.WriteRequest");

        protocol.write(protocol.prepare(write_request));
    }

    static Counts writeV2(PrometheusRemoteWriteProtocol & protocol, std::unique_ptr<ReadBuffer> body, HTTPServerResponse & response)
    {
        google::protobuf::Arena arena;
        PrometheusRemoteWriteProtocol::PreparedRequest prepared;
        try
        {
            const auto & write_request
                = parseRequest<io::prometheus::write::v2::Request>(std::move(body), arena, "io.prometheus.write.v2.Request");
            if (write_request.symbols().empty() && write_request.timeseries().empty() && write_request.unknown_fields().field_count())
                throwNotMessage("io.prometheus.write.v2.Request");

            prepared = protocol.prepare(write_request);
        }
        catch (...)
        {
            /// Nothing of the request is written, so it reports zeros.
            setWrittenCounts(response, {});
            throw;
        }

        /// A write which fails or times out can leave a part of the request in the table, so it reports nothing.
        const Counts counts = prepared.counts;
        protocol.write(std::move(prepared));
        setWrittenCounts(response, counts);
        return counts;
    }
#endif
};

/// Implementation of the remote-read protocol.
class PrometheusRequestHandler::ReadImpl : public ImplWithContext
{
public:
    using ImplWithContext::ImplWithContext;

    void beforeHandlingRequest(HTTPServerRequest & request) override
    {
        LOG_DEBUG(log(), "Handling remote read request from {}", request.get("User-Agent", ""));
        chassert(config().type == PrometheusRequestHandlerConfig::Type::Read
            || config().type == PrometheusRequestHandlerConfig::Type::APIv1);
    }

    void handlingRequestWithContext(HTTPServerRequest & request, HTTPServerResponse & response) override
    {
        rejectURLPathRoutingForNonWriteEndpoint();

#if USE_PROMETHEUS_PROTOBUFS
        checkHTTPHeader(request, "Content-Type", "application/x-protobuf");
        checkHTTPHeader(request, "Content-Encoding", "snappy");

        auto table = DatabaseCatalog::instance().getTable(getTimeSeriesTableID(), context);
        PrometheusRemoteReadProtocol protocol{table, context};

        prometheus::ReadRequest read_request;

        {
            ProtobufZeroCopyInputStreamFromReadBuffer zero_copy_input_stream{
                std::make_unique<SnappyBasicReadBuffer>(wrapReadBufferPointer(request.getStream()))};

            try
            {
                if (!read_request.ParseFromZeroCopyStream(&zero_copy_input_stream))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot parse ReadRequest");
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::SNAPPY_UNCOMPRESS_FAILED)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot decode the request body: {}", e.message());
                throw;
            }
        }

        /// Prometheus remote-read uses raw snappy block compression (not the snappy framing format
        /// used by `SnappyFramedWriteBuffer` for HTTP `Content-Encoding`). Serialize the response
        /// straight into the compression buffer, then drop the `prometheus::ReadResponse` object
        /// tree before finalizing `SnappyBasicWriteBuffer`, so only the accumulated serialized data
        /// (not the object tree) is held while it is compressed into a single raw snappy block.
        response.setContentType("application/x-protobuf");
        response.set("Content-Encoding", "snappy");

        auto & out = getOutputStream(response);
        SnappyBasicWriteBuffer snappy_out(&out);
        {
            prometheus::ReadResponse read_response;

            size_t num_queries = read_request.queries_size();
            for (size_t i = 0; i != num_queries; ++i)
            {
                const auto & query = read_request.queries(static_cast<int>(i));
                auto & new_query_result = *read_response.add_results();
                protocol.readTimeSeries(
                    *new_query_result.mutable_timeseries(),
                    query.start_timestamp_ms(),
                    query.end_timestamp_ms(),
                    query.matchers(),
                    query.hints());
            }

#    if 0
            LOG_DEBUG(log, "ReadResponse = {}", read_response.DebugString());
#    endif

            /// The zero-copy stream is intentionally not finalized here: finalizing it would flush
            /// and compress `snappy_out` while the object tree is still alive. Serialization leaves
            /// all bytes buffered in `snappy_out`; compression happens in `snappy_out.finalize()`
            /// below, after the object tree has been released.
            ProtobufZeroCopyOutputStreamFromWriteBuffer zero_copy_output_stream{snappy_out};
            if (!read_response.SerializeToZeroCopyStream(&zero_copy_output_stream))
                throw Exception(ErrorCodes::CANNOT_WRITE_TO_OSTREAM, "Failed to serialize the Prometheus ReadResponse");
        }
        snappy_out.finalize();

#else
        UNUSED(request, response);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Prometheus remote read protocol is disabled");
#endif
    }
};

/// Handles the read-only query, metadata, and capability endpoints of the Prometheus HTTP API
/// (/api/v1/query, /api/v1/query_range, /api/v1/series, /api/v1/labels, /api/v1/label/<name>/values, /api/v1/metadata, /api/v1/features).
class PrometheusRequestHandler::QueryImpl : public ImplWithContext
{
public:
    using ImplWithContext::ImplWithContext;

    [[nodiscard]] bool shouldParseFormFromRequestBody(const HTTPServerRequest & /* request */) const override { return true; }

    [[nodiscard]] bool sendsJSONErrors() const override { return true; }

    void beforeHandlingRequest(HTTPServerRequest & request) override
    {
        LOG_DEBUG(log(), "Handling Prometheus HTTP API query request from {}", request.get("User-Agent", ""));
        chassert(config().type == PrometheusRequestHandlerConfig::Type::Query
            || config().type == PrometheusRequestHandlerConfig::Type::APIv1);
    }

    bool isSettingLikeParameter(const String & name) override
    {
        /// Empty parameter appears when URL like ?&a=b or a=b&&c=d. Just skip them for user's convenience.
        if (name.empty())
            return false;

        /// Parameters of other Prometheus-compatible servers; `nocache` and `partial_response=false` are mapped in getSettingsFromParams.
        static const NameSet ignored_param_names{"nocache", "trace", "round_digits", "partial_response", "dedup"};
        if (ignored_param_names.contains(name) || unsupported_param_names.contains(name))
            return false;

        /// Some parameters (default_format, everything used in the code above) do not belong to the
        /// Settings class. `limit` is defined by Prometheus on these endpoints, so it must not fall through to the ClickHouse setting.
        static const NameSet reserved_param_names{"user", "password", "query", "time", "start", "end", "step", "match[]", "limit", "limit_per_metric", "metric", "lookback_delta", "database", "table"};
        return !reserved_param_names.contains(name);
    }

    [[nodiscard]] SettingsChanges getSettingsFromParams() const override
    {
        SettingsChanges changes;
        if (hasParamValue("nocache", true))
            changes.push_back({"use_query_cache", false});
        if (hasParamValue("partial_response", false))
            changes.push_back({"skip_unavailable_shards", false});
        return changes;
    }

    [[nodiscard]] bool isQueryTextParameter(const String & name) const override
    {
        /// Case-insensitive, like the `params->get` lookups above.
        return Poco::icompare(name, "query") == 0 || Poco::icompare(name, "match[]") == 0;
    }

    /// Parses the optional `limit` parameter of the metadata endpoints: the maximum number of returned items,
    /// with 0 (the default) meaning no limit.
    [[nodiscard]] UInt64 getLimitParam() const
    {
        String limit_param = params->get("limit", "");
        if (limit_param.empty())
            return 0;

        Int64 parsed_limit = 0;
        if (!tryParse(parsed_limit, limit_param.data(), limit_param.size()) || (parsed_limit < 0))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Invalid value of the 'limit' parameter: '{}', expected a non-negative integer",
                            limit_param);
        return static_cast<UInt64>(parsed_limit);
    }

    void handlingRequestWithContext(HTTPServerRequest & request, HTTPServerResponse & response) override
    {
        const String & uri = request.getURI();
        /// This endpoint accepts user/password (and other secrets) as query-string parameters via
        /// authenticateUserByHTTP, so the URI must be masked before it reaches the logs.
        LOG_DEBUG(log(), "Processing Prometheus HTTP API query request: method={}, uri={}", request.getMethod(), parent().getURIForLogging(request));

        response.setContentType("application/json");

        /// `X-ClickHouse-Summary` is built from the progress passed to the output buffer.
        context->setProgressCallback(
            [&out = parent().getOutputStream(response), &request_context = context](const Progress & progress)
            { out.onProgress(progress, request_context); });

        /// A failed table lookup goes to the outer handler, which keeps its HTTP status (e.g. 404 for an unknown table).
        /// With URL path routing the handler is write-only: the lookup is skipped, and the request is rejected in the `try` block below.
        StoragePtr table;
        /// Decode once for both table lookup and suffix-based endpoint dispatch.
        /// Decoding also handles percent-encoded label names in /label/<name>/values.
        const String uri_path = Poco::URI(uri).getPath();
        if (!config().enable_table_name_url_routing && !uri_path.ends_with("/format_query") && !uri_path.ends_with("/features"))
            table = DatabaseCatalog::instance().getTable(getTimeSeriesTableID(), context);

        try
        {
            /// Inside the `try` block, so the rejection is reported in the Prometheus JSON error envelope.
            rejectURLPathRoutingForNonWriteEndpoint();

            for (const auto & name : unsupported_param_names)
                if (params->has(name))
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The '{}' parameter is not supported", name);

            /// Deduplication and partial responses are not implemented; `dedup=false` and `partial_response=false` ask only for the default.
            if (hasParamValue("dedup", true))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'dedup=true' parameter is not supported");
            if (hasParamValue("partial_response", true))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The 'partial_response=true' parameter is not supported");

            setResponseCompression(request, response);

            if (uri_path.ends_with("/format_query"))
            {
                /// The format_query endpoint only parses and reformats the given PromQL expression,
                /// so it doesn't need the TimeSeries table.
                formatQuery(getOutputStream(response), params->get("query", ""));
                return;
            }

            if (uri_path.ends_with("/features"))
            {
                writeFeatures(getOutputStream(response));
                return;
            }

            PrometheusHTTPProtocolAPI protocol{table, context};

            /// Sends the whole body before QueryFinish is logged: the compressor first, then the HTTP buffer.
            auto query_finish_callback = [&]()
            {
                getOutputStream(response).finalize();
                parent().getOutputStream(response).finalize();
            };

            if (uri_path.ends_with("/query_range"))
            {
                String query = params->get("query", "");
                setLogCommentToPromQL(query);
                String start = params->get("start", "");
                String end = params->get("end", "");
                String step = params->get("step", "");
                String lookback_delta = params->get("lookback_delta", "");

                /// TODO: Support the following **optional** query parameters:
                /// - timeout=<duration>: Evaluation timeout
                /// - limit=<number>: Maximum number of returned series

                PrometheusHTTPProtocolAPI::Params params
                {
                    .type = PrometheusHTTPProtocolAPI::Type::Range,
                    .promql_query = query,
                    .time_param = "",
                    .start_param = start,
                    .end_param = end,
                    .step_param = step,
                    .lookback_delta_param = lookback_delta,
                };

                protocol.executePromQLQuery(getOutputStream(response), params, query_finish_callback);
            }
            else if (uri_path.ends_with("/query"))
            {
                String query = params->get("query", "");
                setLogCommentToPromQL(query);
                String time = params->get("time", "");
                String lookback_delta = params->get("lookback_delta", "");

                /// TODO: Support optional parameters same as for the range query.

                PrometheusHTTPProtocolAPI::Params params
                {
                    .type = PrometheusHTTPProtocolAPI::Type::Instant,
                    .promql_query = query,
                    .time_param = time,
                    .start_param = "",
                    .end_param = "",
                    .step_param = "",
                    .lookback_delta_param = lookback_delta,
                };

                protocol.executePromQLQuery(getOutputStream(response), params, query_finish_callback);
            }
            else if (uri_path.ends_with("/federate"))
            {
                response.setContentType("text/plain; version=0.0.4; charset=utf-8; escaping=underscores");
                protocol.federate(getOutputStream(response), params->getAll("match[]"), query_finish_callback);
            }
            else if (uri_path.ends_with("/parse_query"))
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The parse_query endpoint is not implemented");
            }
            else if (uri_path.ends_with("/series"))
            {
                Strings match = params->getAll("match[]");
                String start = params->get("start", "");
                String end = params->get("end", "");
                UInt64 limit = getLimitParam();

                protocol.getSeries(getOutputStream(response), match, start, end, limit, query_finish_callback);
            }
            else if (uri_path.ends_with("/metadata"))
            {
                String metric = params->get("metric", "");
                /// Both limit parameters are optional; negative values are accepted and mean "no limit", like in Prometheus.
                Int64 limit = getMetadataLimitParam("limit");
                Int64 limit_per_metric = getMetadataLimitParam("limit_per_metric");

                protocol.getMetadata(getOutputStream(response), metric, limit, limit_per_metric, query_finish_callback);
            }
            else if (uri_path.ends_with("/labels"))
            {
                Strings match = params->getAll("match[]");
                String start = params->get("start", "");
                String end = params->get("end", "");
                UInt64 limit = getLimitParam();

                protocol.getLabels(getOutputStream(response), match, start, end, limit, query_finish_callback);
            }
            else if (auto label_name = extractLabelValuesName(uri_path))
            {
                Strings match = params->getAll("match[]");
                String start = params->get("start", "");
                String end = params->get("end", "");
                UInt64 limit = getLimitParam();

                protocol.getLabelValues(getOutputStream(response), *label_name, match, start, end, limit, query_finish_callback);
            }
            else
            {
                LOG_ERROR(log(), "No matching endpoint found for URI: {}, method: {}", parent().getURIForLogging(request), request.getMethod());
                response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
                writeString(R"({"status":"error","errorType":"not_found","error":"API endpoint not found"})", getOutputStream(response));
            }
        }
        catch (const Exception & e)
        {
            /// Once the response header has been sent we can no longer produce
            /// a well-formed Prometheus error response. So we let the outer handler
            /// abort the chunked stream via cancelWithException() instead.
            auto & http_out = parent().getOutputStream(response);
            if (response.sent() || http_out.count() != http_out.offset())
                throw;

            /// If the compressor already passed part of the body on, drop it and send the error uncompressed.
            auto & compressed = parent().compressed_write_buffer;
            if (compressed && compressed->count() != compressed->offset())
            {
                parent().dropped_compressed_write_buffer = std::move(compressed);
                http_out.setCompressionMethodHeader(CompressionMethod::None);
            }

            /// Drop any partial success body still sitting in the output buffer
            /// before writing the error response.
            auto & out = getOutputStream(response);
            out.rejectBufferedDataSave();

            if (parent().thread_trace_context)
                parent().thread_trace_context->root_span.addAttribute(e);

            /// A schema-version rejection (see TimeSeriesVersion.h) is a problem with the server or the table,
            /// not with the query: report it as an internal error so that clients don't attribute it
            /// to the PromQL expression.
            bool server_side_error = (e.code() == ErrorCodes::INCOMPATIBLE_SCHEMA);
            /// The error body is JSON, also for endpoints whose success body is not.
            response.setContentType("application/json");
            response.setStatusAndReason(
                server_side_error ? Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR : Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
            String error_str;
            WriteBufferFromString error_buf(error_str);
            writePrometheusError(error_buf, server_side_error ? "internal" : "bad_data", e.message());
            error_buf.finalize();
            writeString(error_str, out);

            LOG_ERROR(log(), "Error executing query: {}", e.displayText());
        }
    }

private:
    /// Compresses the response with a method from the Accept-Encoding header, like the HTTP interface does.
    void setResponseCompression(const HTTPServerRequest & request, HTTPServerResponse & response)
    {
        /// Every variant depends on Accept-Encoding, so shared caches must key on it even for an uncompressed one.
        addVaryField(response, "Accept-Encoding");

        const auto & settings = context->getSettingsRef();
        CompressionMethod method = chooseHTTPCompressionMethod(request.get("Accept-Encoding", ""));
        if (method == CompressionMethod::None || !settings[Setting::enable_http_compression])
            return;

        auto & out = parent().getOutputStream(response);
        parent().compressed_write_buffer = wrapWriteBufferWithCompressionMethod(
            &out,
            method,
            getContentEncodingCompressionLevel(method, settings[Setting::http_zlib_compression_level]),
            /* zstd_window_log = */ 0,
            SnappyMode::Framed,
            DBMS_DEFAULT_BUFFER_SIZE,
            /* existing_memory = */ nullptr,
            /* alignment = */ 0,
            /* compress_empty = */ false);
        out.setCompressionMethodHeader(method);
    }

    /// These parameters change which series a client gets, so they are rejected and never ignored.
    static inline const NameSet unsupported_param_names{"extra_label", "extra_filters", "extra_filters[]"};

    /// Checks every value of a boolean parameter, because a client may repeat it.
    [[nodiscard]] bool hasParamValue(const String & name, bool value) const
    {
        bool found = false;
        for (const auto & param_value : params->getAll(name))
            found |= (parseBoolParam(name, param_value) == value);
        return found;
    }

    /// Accepts the spellings of Go's strconv.ParseBool, which Thanos uses for these parameters.
    static bool parseBoolParam(const String & name, const String & value)
    {
        static const NameSet true_values{"1", "t", "T", "true", "TRUE", "True"};
        static const NameSet false_values{"0", "f", "F", "false", "FALSE", "False"};
        if (true_values.contains(value))
            return true;
        if (false_values.contains(value))
            return false;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid value of the '{}' parameter: '{}', expected a boolean", name, value);
    }

    /// Records the PromQL text in query_log unless the request or the user's profile sets its own log_comment.
    void setLogCommentToPromQL(const String & query)
    {
        /// The query text in query_log is masked by `query_masking_rules`, so this copy of the query is masked too.
        if (!params->has("log_comment") && context->getSettingsRef()[Setting::log_comment].value.empty())
            context->setSetting("log_comment", wipeSensitiveDataAndCutToLength(query, 0, /* wipe_sensitive= */ true));
    }

    /// Handles the format_query endpoint: parses the PromQL expression given in the 'query' parameter
    /// and writes it back serialized from the parsed tree, i.e. with the whitespace normalized,
    /// the comments removed, and the redundant parentheses dropped.
    static void formatQuery(WriteBuffer & out, const String & query)
    {
        PrometheusQueryTree promql_tree;
        promql_tree.parse(query);

        writeString(R"({"status":"success","data":)", out);
        writeJSONString(promql_tree.toString(), out, getDefaultFormatSettings());
        writeChar('}', out);
    }

    /// Serialize capability names as JSON booleans, without manually escaping names or managing commas.
    static void writeFeatureGroup(WriteBuffer & out, std::string_view category, const std::vector<std::string_view> & capabilities)
    {
        const auto & format_settings = getDefaultFormatSettings();
        writeJSONString(category, out, format_settings);
        writeChar(':', out);
        writeChar('{', out);
        bool first = true;
        for (const auto capability : capabilities)
        {
            if (!first)
                writeChar(',', out);
            first = false;
            writeJSONString(capability, out, format_settings);
            writeString(":true", out);
        }
        writeChar('}', out);
    }

    static void writeFeatures(WriteBuffer & out)
    {
        /// Supported features may have limitations on particular argument forms.
        writeString(R"({"status":"success","data":{)", out);
        writeFeatureGroup(out, "api", {
            "label_values_match", "time_range_labels", "time_range_series",
        });
        writeChar(',', out);
        writeFeatureGroup(out, "promql", PrometheusQueryToSQL::getSupportedSyntaxFeatures());
        writeChar(',', out);
        writeFeatureGroup(out, "promql_functions", PrometheusQueryToSQL::getSupportedFunctions());
        writeChar(',', out);
        writeFeatureGroup(out, "promql_operators", PrometheusQueryToSQL::getSupportedOperators());
        writeString("}}", out);
    }

    /// Parses an optional integer parameter of the metadata endpoint; an absent parameter defaults to -1 (no limit).
    [[nodiscard]] Int64 getMetadataLimitParam(const String & name) const
    {
        String value = params->get(name, "");
        if (value.empty())
            return -1;

        Int64 result = 0;
        if (!tryParse(result, value.data(), value.size()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Invalid value of the '{}' parameter: '{}', expected an integer", name, value);
        return result;
    }

    /// Extracts the label name from a label-values endpoint path ".../label/<name>/values".
    /// Returns std::nullopt when `uri_path` isn't a valid label-values endpoint.
    static std::optional<String> extractLabelValuesName(std::string_view uri_path)
    {
        static constexpr std::string_view values_suffix = "/values";
        static constexpr std::string_view label_segment = "/label";

        if (!uri_path.ends_with(values_suffix))
            return std::nullopt;

        /// Strip the "/values" suffix, leaving "<prefix>/label/<name>".
        std::string_view without_values = uri_path.substr(0, uri_path.size() - values_suffix.size());

        /// A label name never contains '/', so it is the last path segment.
        size_t name_slash = without_values.rfind('/');
        if (name_slash == std::string_view::npos)
            return std::nullopt;

        std::string_view label_name = without_values.substr(name_slash + 1);
        if (label_name.empty())
            return std::nullopt;

        /// The segment before the name must be "/label".
        if (!without_values.substr(0, name_slash).ends_with(label_segment))
            return std::nullopt;

        return String{label_name};
    }
};


/// Handles all Prometheus "/api/v1" protocols, dispatching each request to the
/// Write, Read, or Query implementation based on its path.
class PrometheusRequestHandler::APIv1Impl : public Impl
{
public:
    explicit APIv1Impl(PrometheusRequestHandler & parent)
        : Impl(parent)
        , write_impl(parent)
        , read_impl(parent)
        , query_impl(parent)
    {
    }

    void beforeHandlingRequest(HTTPServerRequest & request) override
    {
        chassert(config().type == PrometheusRequestHandlerConfig::Type::APIv1);
        current_impl = &getImpl(request);
        current_impl->beforeHandlingRequest(request);
    }

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response) override
    {
        /// `current_impl` was selected in beforeHandlingRequest().
        /// Forward the whole request to it so its own authentication, context setup,
        /// and endpoint dispatch run exactly as for a dedicated single-protocol handler.
        current_impl->handleRequest(request, response);
    }

    void onException() override
    {
        if (current_impl)
            current_impl->onException();
    }

    [[nodiscard]] bool sendsJSONErrors() const override { return current_impl && current_impl->sendsJSONErrors(); }

    /// The request URI is recorded before `current_impl` is selected, so the PromQL parameters are hidden for any endpoint.
    [[nodiscard]] bool isQueryTextParameter(const String & name) const override { return query_impl.isQueryTextParameter(name); }

private:
    /// Selects the implementation for a request based on the trailing segment of its path,
    /// so the same endpoint works both bare ("/api/v1/write") and behind a configured prefix
    /// ("/prefix/api/v1/write").
    Impl & getImpl(const HTTPServerRequest & request)
    {
        /// Get the decoded URL path (without the query string).
        /// This runs before `handleRequest`, so a malformed request target must be reported as a bad request here too.
        String path;
        try
        {
            path = Poco::URI(request.getURI()).getPath();
        }
        catch (const Poco::URISyntaxException &)
        {
            throwInvalidRequestURI(request);
        }

        if (path.ends_with("/write"))
            return write_impl;

        /// With `enable_table_name_url_routing` the handler is write-only, but this is checked by the read
        /// and query implementations after authentication, see `rejectURLPathRoutingForNonWriteEndpoint`.
        if (path.ends_with("/read"))
            return read_impl;

        /// All other /api/v1/* endpoints (query, query_range, series, labels, label/<name>/values, metadata, features)
        /// are served by the Query implementation, which itself returns 404 for unknown paths.
        return query_impl;
    }

    WriteImpl write_impl;
    ReadImpl read_impl;
    QueryImpl query_impl;
    Impl * current_impl = nullptr;
};


PrometheusRequestHandler::PrometheusRequestHandler(
    IServer & server_,
    const PrometheusRequestHandlerConfig & config_,
    const AsynchronousMetrics & async_metrics_,
    std::shared_ptr<PrometheusMetricsWriter> metrics_writer_,
    std::unordered_map<String, String> response_headers_)
    : server(server_)
    , config(config_)
    , async_metrics(async_metrics_)
    , metrics_writer(metrics_writer_)
    , log(getLogger("PrometheusRequestHandler"))
{
    response_headers = std::move(response_headers_);
    createImpl();
}

PrometheusRequestHandler::~PrometheusRequestHandler() = default;

void PrometheusRequestHandler::createImpl()
{
    switch (config.type)
    {
        case PrometheusRequestHandlerConfig::Type::Metrics:
        {
            impl = std::make_unique<MetricsImpl>(*this);
            return;
        }
        case PrometheusRequestHandlerConfig::Type::Write:
        {
            impl = std::make_unique<WriteImpl>(*this);
            return;
        }
        case PrometheusRequestHandlerConfig::Type::Read:
        {
            impl = std::make_unique<ReadImpl>(*this);
            return;
        }
        case PrometheusRequestHandlerConfig::Type::Query:
        {
            impl = std::make_unique<QueryImpl>(*this);
            return;
        }
        case PrometheusRequestHandlerConfig::Type::APIv1:
        {
            impl = std::make_unique<APIv1Impl>(*this);
            return;
        }
    }
    UNREACHABLE();
}

void PrometheusRequestHandler::handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event_)
{
    DB::setThreadName(ThreadName::PROMETHEUS_HANDLER);
    applyHTTPResponseHeaders(response, response_headers);

    SCOPE_EXIT({
        if (thread_trace_context)
            thread_trace_context->root_span.addAttribute("clickhouse.http_status", response.getStatus());
        thread_trace_context.reset();
    });

    /// A request that never reached the user's sampling, e.g. one failing authentication, is sampled by the server's settings.
    const auto start_time_us
        = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    auto trace_if_not_sampled = [&]
    {
        if (thread_trace_context)
            return;
        thread_trace_context = startTracing(request, Context::getGlobalContextInstance());
        thread_trace_context->root_span.start_time_us = start_time_us;
    };

    try
    {
        write_event = write_event_;
        http_method = request.getMethod();
        chassert(!write_buffer_from_response); /// Nothing is written to the response yet.

        parseClientTraceContext(request);
        /// A client trace starts before authentication, so that requests failing there are traced too.
        /// Metrics requests have no user, so the server's settings decide whether to trace them.
        if (client_trace_context.isTraceEnabled() || config.type == PrometheusRequestHandlerConfig::Type::Metrics)
            thread_trace_context = startTracing(request, Context::getGlobalContextInstance());

        /// Make keep-alive works.
        if (request.getVersion() == HTTPServerRequest::HTTP_1_1)
            response.setChunkedTransferEncoding(true);

        setResponseDefaultHeaders(response);

        impl->beforeHandlingRequest(request);
        impl->handleRequest(request, response);
        trace_if_not_sampled();

        fiu_do_on(FailPoints::prometheus_handler_finalize_throw,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while finalizing the Prometheus response");
        });
        if (compressed_write_buffer)
            compressed_write_buffer->finalize();
        getOutputStream(response).finalize();
    }
    catch (...)
    {
        trace_if_not_sampled();
        thread_trace_context->root_span.addAttribute(std::current_exception());

        tryLogCurrentException(log);

        ExecutionStatus status = ExecutionStatus::fromCurrentException("", send_stacktrace);
        String message = status.message;

        /// Prometheus clients can parse an error of the query API only in its JSON format.
        if (impl->sendsJSONErrors() && !response.sent())
        {
            response.setContentType("application/json");
            auto http_status = exceptionCodeToHTTPStatus(status.code);
            std::string_view error_type = "bad_data";
            if (http_status == Poco::Net::HTTPResponse::HTTP_NOT_FOUND)
                error_type = "not_found";
            else if (http_status == Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE)
                error_type = "unavailable";
            else if (http_status >= Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR)
                error_type = "internal";
            WriteBufferFromOwnString json;
            writePrometheusError(json, error_type, status.message);
            message = json.str();
        }

        getOutputStream(response).cancelWithException(request, status.code, message, compressed_write_buffer.get());

        tryCallOnException();
    }

    /// Only now, because cancelling it before the response is finished would flush it into the response.
    if (dropped_compressed_write_buffer)
        dropped_compressed_write_buffer->cancel();
}

void PrometheusRequestHandler::parseClientTraceContext(const HTTPServerRequest & request)
{
    if (request.has("traceparent"))
    {
        std::string opentelemetry_traceparent = request.get("traceparent");
        std::string error;
        if (!client_trace_context.parseTraceparentHeader(opentelemetry_traceparent, error))
            LOG_DEBUG(log, "Failed to parse OpenTelemetry traceparent header '{}': {}", opentelemetry_traceparent, error);
        client_trace_context.tracestate = request.get("tracestate", "");
    }
}

OpenTelemetry::TracingContextHolderPtr PrometheusRequestHandler::startTracing(const HTTPServerRequest & request, const ContextPtr & settings_context)
{
    /// Before authentication the global context is used. It is taken from `Context` rather than from `IServer::context`,
    /// which throws in standalone Keeper. Standalone Keeper has no span log, so the spans are not recorded there.
    auto holder = std::make_unique<OpenTelemetry::TracingContextHolder>("PrometheusRequestHandler",
        client_trace_context,
        settings_context->getSettingsRef(),
        settings_context->getOpenTelemetrySpanLog());
    holder->root_span.kind = OpenTelemetry::SpanKind::SERVER;
    holder->root_span.addAttribute("clickhouse.uri", [&] { return getURIForLogging(request); });
    holder->root_span.addAttribute("http.referer", request.get("Referer", ""));
    holder->root_span.addAttribute("http.user.agent", request.get("User-Agent", ""));
    holder->root_span.addAttribute("http.method", request.getMethod());
    return holder;
}

String PrometheusRequestHandler::getURIForLogging(const HTTPServerRequest & request) const
{
    return maskSensitiveQueryParametersInURI(request.getURI(), [this](const String & name) { return impl->isQueryTextParameter(name); });
}

WriteBufferFromHTTPServerResponse & PrometheusRequestHandler::getOutputStream(HTTPServerResponse & response)
{
    if (write_buffer_from_response)
        return *write_buffer_from_response;

    write_buffer_from_response = std::make_unique<WriteBufferFromHTTPServerResponse>(
        response, http_method == HTTPRequest::HTTP_HEAD, write_event, http_response_buffer_size);

    return *write_buffer_from_response;
}

void PrometheusRequestHandler::tryCallOnException()
{
    try
    {
        if (impl)
            impl->onException();
    }
    catch (...)
    {
        tryLogCurrentException(log, "onException");
    }
}

}
