#include <Processors/Formats/Impl/AvroConfluentSchemaRegistry.h>

#if USE_AVRO

#include <algorithm>
#include <functional>

#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/HashTable/Hash.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/SipHash.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/maskURIPassword.h>

#include <base/sleep.h>

#include <Core/Settings.h>

#include <Formats/FormatSettings.h>

#include <IO/HTTPCommon.h>

#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <Processors/Formats/Impl/AvroRowInputFormat.h>

#include <QueryPipeline/ExecutionSpeedLimits.h>

#include <Compiler.hh>
#include <ValidSchema.hh>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPCredentials.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/NetException.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Poco/URI.h>


namespace CurrentMetrics
{
    extern const Metric AvroSchemaCacheBytes;
    extern const Metric AvroSchemaCacheCells;
    extern const Metric AvroSchemaRegistryCacheBytes;
    extern const Metric AvroSchemaRegistryCacheCells;
}

namespace DB
{

namespace Setting
{
    extern const SettingsSeconds max_execution_time;
    extern const SettingsOverflowMode timeout_overflow_mode;
}

namespace ErrorCodes
{
#if USE_AVRO_RUST
    extern const int AVRO_EXCEPTION;
#endif
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int INCOMPATIBLE_SCHEMA;
    extern const int NETWORK_ERROR;
    extern const int RECEIVED_ERROR_TOO_MANY_REQUESTS;
    extern const int SOCKET_TIMEOUT;
}

ConfluentSchemaRegistry::ConfluentSchemaRegistry(const std::string & base_url_, size_t schema_cache_max_size)
    : base_url(base_url_)
    , schema_cache(CurrentMetrics::AvroSchemaCacheBytes, CurrentMetrics::AvroSchemaCacheCells, schema_cache_max_size)
    , register_cache(CurrentMetrics::AvroSchemaCacheBytes, CurrentMetrics::AvroSchemaCacheCells, schema_cache_max_size)
{
    if (base_url.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Empty Schema Registry URL");
}

namespace
{

ConnectionTimeouts buildTimeouts(const FormatSettings::AvroSchemaRegistryTimeouts & timeouts)
{
    return ConnectionTimeouts()
        .withConnectionTimeout(timeouts.connection_timeout)
        .withSendTimeout(timeouts.send_timeout)
        .withReceiveTimeout(timeouts.receive_timeout);
}

/// Decide whether a `DB::Exception` thrown while talking to the registry should
/// be retried. We only retry on transport-level errors; schema/protocol errors
/// stay fatal so a misconfigured user does not wait through every retry.
bool isRetryableException(const Exception & e)
{
    const int code = e.code();
    if (code == ErrorCodes::NETWORK_ERROR
        || code == ErrorCodes::SOCKET_TIMEOUT
        || code == ErrorCodes::RECEIVED_ERROR_TOO_MANY_REQUESTS)
        return true;
    if (const auto * http = dynamic_cast<const HTTPException *>(&e))
    {
        const auto status = http->getHTTPStatus();
        return status == Poco::Net::HTTPResponse::HTTP_REQUEST_TIMEOUT
            || status == Poco::Net::HTTPResponse::HTTP_TOO_MANY_REQUESTS
            || (static_cast<int>(status) >= 500 && static_cast<int>(status) < 600);
    }
    return false;
}

/// Throws on `KILL QUERY` and at `max_execution_time` in the `throw` overflow mode. Without a query, as for the
/// external data of an HTTP request, which is read before the query starts, the time counts from this call.
std::function<void()> makeTimeLimitCheck()
{
    auto query_context = CurrentThread::tryGetQueryContext();
    if (!query_context)
        return {};
    if (auto query_status = query_context->getProcessListElementSafe())
        return [query_status] { std::ignore = query_status->checkTimeLimit(); };

    const auto & settings = query_context->getSettingsRef();
    ExecutionSpeedLimits limits;
    limits.max_execution_time = settings[Setting::max_execution_time];
    if (limits.max_execution_time.totalMicroseconds() == 0)
        return {};
    const OverflowMode overflow_mode = settings[Setting::timeout_overflow_mode];
    return [limits, overflow_mode, watch = Stopwatch()] { std::ignore = limits.checkTimeLimit(watch.elapsed(), overflow_mode); };
}

/// Sleeps in short steps, so that `KILL QUERY` and an expired `max_execution_time` interrupt the backoff.
void sleepBeforeRetry(UInt64 milliseconds, const std::function<void()> & check)
{
    static constexpr UInt64 check_interval_ms = 100;
    while (true)
    {
        /// Throws on `KILL QUERY` and in the `throw` overflow mode; the `break` mode keeps waiting.
        if (check)
            check();
        if (milliseconds == 0)
            return;
        const UInt64 step = std::min(milliseconds, check_interval_ms);
        sleepForMilliseconds(step);
        milliseconds -= step;
    }
}

/// Run `op` once, then retry on transient transport failures. Backoff doubles
/// each attempt up to a 10-second cap.
template <typename Op>
auto runWithRetry(
    const FormatSettings::AvroSchemaRegistryRetryConfig & retry,
    const std::string & operation_for_log,
    Op && op) -> decltype(op(std::declval<const std::function<void()> &>()))
{
    static constexpr UInt64 max_backoff_ms = 10000;
    /// Cap each individual sleep (including the first) at `max_backoff_ms`.
    UInt64 backoff_ms = std::min<UInt64>(std::max<UInt64>(retry.initial_backoff_ms, 1), max_backoff_ms);
    UInt64 attempt = 0;
    const auto check = makeTimeLimitCheck();
    while (true)
    {
        try
        {
            return op(check);
        }
        catch (const Exception & e)
        {
            if (attempt >= retry.max_retries || !isRetryableException(e))
                throw;
            LOG_DEBUG(
                getLogger("ConfluentSchemaRegistry"),
                "Retry {}/{} for {} after transient error: {}",
                attempt + 1, retry.max_retries, operation_for_log, e.displayText());
        }
        sleepBeforeRetry(backoff_ms, check);
        backoff_ms = std::min(backoff_ms * 2, max_backoff_ms);
        ++attempt;
    }
}

}

ConfluentSchemaRegistry::ReadSchemaResult ConfluentSchemaRegistry::getSchema(
    uint32_t id,
    const FormatSettings::AvroSchemaRegistryTimeouts & timeouts,
    const FormatSettings::AvroSchemaRegistryRetryConfig & retry)
{
    auto [schema, loaded] = schema_cache.getOrSet(
        id,
        [this, id, &timeouts, &retry]()
        {
#if USE_AVRO_RUST
            return fetchSchema(id, timeouts, retry);
#else
            return std::make_shared<ReadSchema>(fetchSchema(id, timeouts, retry));
#endif
        });
#if USE_AVRO_RUST
    return schema;
#else
    return *schema;
#endif
}

void ConfluentSchemaRegistry::applyAuth(const Poco::URI & url, Poco::Net::HTTPRequest & request) const
{
    if (!url.getUserInfo().empty())
    {
        Context::getGlobalContextInstance()->getHTTPHeaderFilter().checkURIUserInfo(url);

        Poco::Net::HTTPCredentials http_credentials;
        Poco::Net::HTTPBasicCredentials http_basic_credentials;

        http_credentials.fromUserInfo(url.getUserInfo());

        std::string decoded_username;
        Poco::URI::decode(http_credentials.getUsername(), decoded_username);
        http_basic_credentials.setUsername(decoded_username);

        if (!http_credentials.getPassword().empty())
        {
            std::string decoded_password;
            Poco::URI::decode(http_credentials.getPassword(), decoded_password);
            http_basic_credentials.setPassword(decoded_password);
        }

        http_basic_credentials.authenticate(request);
    }
}

ConfluentSchemaRegistry::FetchedReadSchema ConfluentSchemaRegistry::fetchSchema(
    uint32_t id,
    const FormatSettings::AvroSchemaRegistryTimeouts & timeouts,
    const FormatSettings::AvroSchemaRegistryRetryConfig & retry)
{
    auto do_fetch = [&](const std::function<void()> & check) -> FetchedReadSchema
    {
        try
        {
            try
            {
                Poco::URI url(base_url, base_url.getPath() + "/schemas/ids/" + std::to_string(id));
                std::string masked_url = url.toString();
                maskURIUserinfo(masked_url);
                maskPresignedURLParameters(masked_url);
                LOG_TRACE(getLogger("ConfluentSchemaRegistry"), "Fetching schema id = {} from url {}", id, masked_url);

                auto connection_timeouts = buildTimeouts(timeouts);

                Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, url.getPathAndQuery(), Poco::Net::HTTPRequest::HTTP_1_1);
                if (url.getPort())
                    request.setHost(url.getHost(), url.getPort());
                else
                    request.setHost(url.getHost());

                applyAuth(url, request);

                auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, url, connection_timeouts);
                sendHTTPRequest(*session, request)->finalize();

                Poco::Net::HTTPResponse response;
                auto response_body = receiveHTTPResponse(*session, response);
                response_body->setBeforeReadCallback(check);
                assertResponseIsOk(request.getURI(), response, *response_body, false, requestCredentialSecrets(request));

                String response_text;
                readStringUntilEOF(response_text, *response_body);

                Poco::JSON::Parser parser;
                auto json_body = parser.parse(response_text).extract<Poco::JSON::Object::Ptr>();

                auto schema = json_body->getValue<std::string>("schema");
                LOG_TRACE(getLogger("ConfluentSchemaRegistry"), "Successfully fetched schema id = {}\n{}", id, schema);
#if USE_AVRO_RUST
                try
                {
                    return std::make_shared<ReadSchema>(schema, MAX_AVRO_SCHEMA_DEPTH);
                }
                catch (const Exception & e)
                {
                    if (e.code() != ErrorCodes::AVRO_EXCEPTION)
                        throw;
                    std::string_view message = e.message();
                    constexpr std::string_view prefix = "avro::Exception: ";
                    if (message.starts_with(prefix))
                        message.remove_prefix(prefix.size());
                    throw Exception(ErrorCodes::INCORRECT_DATA, "{}", message);
                }
#else
                return avro::compileJsonSchemaFromString(schema, MAX_AVRO_SCHEMA_DEPTH);
#endif
            }
            catch (const Exception &)
            {
                throw;
            }
            catch (const Poco::Net::NetException & e)
            {
                /// Connection refused, DNS failure, host unreachable, broken pipe.
                throw Exception(ErrorCodes::NETWORK_ERROR, "{}: {}", e.displayText(), e.message());
            }
            catch (const Poco::TimeoutException & e)
            {
                throw Exception(ErrorCodes::SOCKET_TIMEOUT, "{}: {}", e.displayText(), e.message());
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(Exception::CreateFromPocoTag{}, e);
            }
            catch (const avro::Exception & e)
            {
                throw Exception::createDeprecated(e.what(), ErrorCodes::INCORRECT_DATA);
            }
        }
        catch (Exception & e)
        {
            e.addMessage("while fetching schema id = " + std::to_string(id));
            throw;
        }
    };

    return runWithRetry(retry, "fetch schema id = " + std::to_string(id), do_fetch);
}

uint32_t ConfluentSchemaRegistry::registerSchema(
    const std::string & subject,
    const avro::ValidSchema & schema,
    const FormatSettings::AvroSchemaRegistryTimeouts & timeouts,
    const FormatSettings::AvroSchemaRegistryRetryConfig & retry)
{
    std::string schema_json = schema.toJson(false);

    /// Cache key is a compact fingerprint: `subject + '\0' + 8-byte SipHash64`.
    /// Storing the full `schema_json` on the value side keeps the key small
    /// while letting us verify equality on hit, defending against hash
    /// collisions.
    std::string cache_key;
    cache_key.reserve(subject.size() + 1 + sizeof(UInt64));
    cache_key.append(subject);
    cache_key.push_back('\0');
    const UInt64 schema_hash = sipHash64(schema_json);
    cache_key.append(reinterpret_cast<const char *>(&schema_hash), sizeof(schema_hash));

    auto do_register_one_attempt = [&](const std::function<void()> & check) -> uint32_t
    {
        try
        {
            try
            {
                /// Percent-encode the subject for use as a path segment.
                std::string encoded_subject;
                Poco::URI::encode(subject, "?#/;+@&=", encoded_subject);

                /// Build the request path directly to preserve percent-encoding.
                /// Poco::URI normalizes paths by decoding %2F -> /, which breaks
                /// subjects containing slashes.
                /// `getPath` returns the decoded path, so encode it again like `getPathAndQuery` does for the schema fetch.
                std::string request_path;
                Poco::URI::encode(base_url.getPath(), "?#", request_path);
                request_path += "/subjects/" + encoded_subject + "/versions";
                LOG_TRACE(getLogger("ConfluentSchemaRegistry"), "Registering schema under subject '{}' at path {}", subject, request_path);

                auto connection_timeouts = buildTimeouts(timeouts);

                Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, request_path, Poco::Net::HTTPRequest::HTTP_1_1);
                request.setContentType("application/vnd.schemaregistry.v1+json");
                if (base_url.getPort())
                    request.setHost(base_url.getHost(), base_url.getPort());
                else
                    request.setHost(base_url.getHost());

                applyAuth(base_url, request);

                /// Build request body: {"schema": "<schema_json>"}
                Poco::JSON::Object body;
                body.set("schema", schema_json);
                std::ostringstream body_stream; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
                body.stringify(body_stream);
                std::string body_str = body_stream.str();
                request.setContentLength(body_str.size());

                auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, base_url, connection_timeouts);
                auto request_body = sendHTTPRequest(*session, request);
                writeString(body_str, *request_body);
                request_body->finalize();

                Poco::Net::HTTPResponse response;
                auto response_stream = receiveHTTPResponse(*session, response);
                response_stream->setBeforeReadCallback(check);

                if (response.getStatus() == Poco::Net::HTTPResponse::HTTP_CONFLICT)
                {
                    std::string response_body;
                    readStringUntilEOF(response_body, *response_stream);

                    /// Confluent Schema Registry returns a JSON object with an "error_code" and a human-readable "message".
                    std::string registry_message = response_body;
                    LOG_TRACE(getLogger("ConfluentSchemaRegistry"), "Received HTTP 409 Conflict from Schema Registry for subject '{}': {}", subject, registry_message);
                    try
                    {
                        Poco::JSON::Parser error_parser;
                        auto error_json = error_parser.parse(response_body).extract<Poco::JSON::Object::Ptr>();
                        if (error_json && error_json->has("message"))
                            registry_message = error_json->getValue<std::string>("message");
                    }
                    catch (const Poco::Exception &) // NOLINT(bugprone-empty-catch)
                    {
                        /// Fall back to the raw body if it is not JSON.
                    }

                    throw Exception(
                        ErrorCodes::INCOMPATIBLE_SCHEMA,
                        "Schema Registry returned HTTP 409 Conflict for subject '{}': {}. This typically means the schema is "
                        "incompatible with an existing version under the subject's compatibility level. One way to resolve "
                        "it is to set the compatibility level to NONE for this subject on the Confluent Schema Registry.",
                        subject, registry_message);
                }

                assertResponseIsOk(request.getURI(), response, *response_stream, false);

                std::string response_text;
                readStringUntilEOF(response_text, *response_stream);

                Poco::JSON::Parser parser;
                auto json_body = parser.parse(response_text).extract<Poco::JSON::Object::Ptr>();
                uint32_t schema_id = json_body->getValue<uint32_t>("id");
                LOG_TRACE(getLogger("ConfluentSchemaRegistry"), "Successfully registered schema under subject '{}', id = {}", subject, schema_id);
                return schema_id;
            }
            catch (const Exception &)
            {
                throw;
            }
            catch (const Poco::Net::NetException & e)
            {
                throw Exception(ErrorCodes::NETWORK_ERROR, "{}: {}", e.displayText(), e.message());
            }
            catch (const Poco::TimeoutException & e)
            {
                throw Exception(ErrorCodes::SOCKET_TIMEOUT, "{}: {}", e.displayText(), e.message());
            }
            catch (const Poco::Exception & e)
            {
                throw Exception(Exception::CreateFromPocoTag{}, e);
            }
            catch (const avro::Exception & e)
            {
                throw Exception::createDeprecated(e.what(), ErrorCodes::INCORRECT_DATA);
            }
        }
        catch (Exception & e)
        {
            e.addMessage("while registering schema under subject '" + subject + "'");
            throw;
        }
    };

    auto do_register = [&]() { return runWithRetry(retry, "register schema under subject '" + subject + "'", do_register_one_attempt); };

    /// `getOrSet` serializes concurrent misses on the same key, so only one
    /// thread issues the POST and the rest wait for the cached result.
    auto [cached, _] = register_cache.getOrSet(
        cache_key,
        [&]() { return std::make_shared<CachedSchemaRegistration>(CachedSchemaRegistration{schema_json, do_register()}); });

    if (cached->schema_json == schema_json)
        return cached->schema_id;

    /// Hash collision: a different schema mapped to the same key. Register
    /// the current schema and overwrite the cache entry.
    uint32_t schema_id = do_register();
    register_cache.set(cache_key, std::make_shared<CachedSchemaRegistration>(CachedSchemaRegistration{std::move(schema_json), schema_id}));
    return schema_id;
}

#define SCHEMA_REGISTRY_CACHE_MAX_SIZE 1000

/// Cache of Schema Registry URL hash -> ConfluentSchemaRegistry
static CacheBase<UInt128, ConfluentSchemaRegistry, UInt128TrivialHash>
    schema_registry_cache(CurrentMetrics::AvroSchemaRegistryCacheBytes, CurrentMetrics::AvroSchemaRegistryCacheCells, SCHEMA_REGISTRY_CACHE_MAX_SIZE);

std::shared_ptr<ConfluentSchemaRegistry> getConfluentSchemaRegistry(const FormatSettings & format_settings)
{
    const auto & base_url = format_settings.avro.schema_registry_url;
    auto [schema_registry, loaded] = schema_registry_cache.getOrSet(
        sipHash128(base_url.data(), base_url.size()),
        [base_url]()
        {
            return std::make_shared<ConfluentSchemaRegistry>(base_url);
        });
    return schema_registry;
}

void clearConfluentSchemaRegistryCache()
{
    schema_registry_cache.clear();
}

}

#endif
