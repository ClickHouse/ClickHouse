#include <Client/AI/BedrockTransport.h>

#if USE_AWS_S3

#include <Common/Exception.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/RemoteHostFilter.h>
#include <IO/AWS/EventStream.h>
#include <IO/AWS/ProfileConfig.h>
#include <IO/AWS/ServiceClient.h>
#include <IO/S3/Client.h>
#include <IO/S3/PocoHTTPClient.h>
#include <Interpreters/Context.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/String.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The name that the requests to both services of Bedrock are signed for. It is also the name that the AWS SDKs
/// look the endpoint of both services up by, in the environment and in the profile (`AWS_ENDPOINT_URL_BEDROCK`).
constexpr auto SIGNING_NAME = "bedrock";

/// How much of a body that is not what the service was expected to answer is shown in an error.
constexpr size_t MAX_SHOWN_BODY_SIZE = 300;

/// The object of a JSON document; nullptr if the text is not a JSON object: an error that comes from a proxy,
/// and not from the service, is often not one.
Poco::JSON::Object::Ptr tryParseJSONObject(const String & text)
{
    try
    {
        Poco::JSON::Parser parser;
        auto parsed = parser.parse(text);
        if (parsed.type() == typeid(Poco::JSON::Object::Ptr))
            return parsed.extract<Poco::JSON::Object::Ptr>();
    }
    catch (const Poco::Exception &) /// NOLINT(bugprone-empty-catch): a body that is not JSON is shown as it is.
    {
    }
    return {};
}

/// A member of a JSON object that is a string; empty otherwise.
String getStringMember(const Poco::JSON::Object::Ptr & object, const String & name)
{
    if (!object || !object->has(name))
        return {};
    auto value = object->get(name);
    return value.isString() ? value.extract<String>() : String{};
}

String describeUnexpectedBody(const String & body)
{
    if (body.empty())
        return "the response has no body";
    if (body.size() <= MAX_SHOWN_BODY_SIZE)
        return body;
    return body.substr(0, MAX_SHOWN_BODY_SIZE) + "...";
}

/// What the error says: the `message` of the JSON of its body.
String getErrorMessage(const String & body)
{
    auto json = tryParseJSONObject(body);
    String message = getStringMember(json, "message");
    if (message.empty())
        message = getStringMember(json, "Message");
    if (message.empty())
        message = describeUnexpectedBody(body);
    return message;
}

/// The error for the name that Bedrock gives it. The errors that all the services of AWS share are known by their
/// names. The rest are the errors of Bedrock itself, and for them the HTTP status tells whether the request
/// is worth sending again.
AWS::Error makeBedrockError(String name, const String & message, int status)
{
    /// "ValidationException", which also comes as "ValidationException:http://internal.amazon.com/coral/..."
    /// and as "com.amazon.coral.validate#ValidationException".
    if (size_t pound = name.find('#'); pound != String::npos)
        name.erase(0, pound + 1);
    if (size_t colon = name.find(':'); colon != String::npos)
        name.erase(colon);

    AWS::Error error = AWS::makeErrorFromName(name, message);
    if (error.type == AWS::ErrorType::UNKNOWN)
    {
        /// `ModelTimeoutException`: the model did not answer in time. The service defines the error as one
        /// that is not repeated, while its HTTP status (408) is of those that are.
        bool retryable = name != "ModelTimeoutException" && AWS::isRetryableHTTPStatus(status);
        error = AWS::Error(AWS::ErrorType::UNKNOWN, name, message, retryable);
    }
    return error;
}

/// An error of Amazon Bedrock: a JSON object with a `message`, named by a header or by the `__type` member.
AWS::Error parseBedrockError(AWS::HTTPResponse & response)
{
    const String body = response.readBody();

    String name = response.getHeader("x-amzn-errortype");
    if (name.empty())
        name = getStringMember(tryParseJSONObject(body), "__type");

    AWS::Error error = makeBedrockError(std::move(name), getErrorMessage(body), response.status);
    error.request_id = response.getHeader("x-amzn-requestid");
    return error;
}

ai::bedrock::TransportResponse makeFailedResponse(const AWS::Error & error)
{
    ai::bedrock::TransportResponse response;
    response.status = error.http_status;
    response.error_name = error.code;
    response.error_message = error.message;
    response.retryable = error.retryable;
    response.request_id = error.request_id;
    return response;
}

ai::bedrock::TransportResponse makeSuccessfulResponse(const AWS::HTTPResponse & http_response)
{
    ai::bedrock::TransportResponse response;
    response.success = true;
    response.status = http_response.status;
    response.request_id = http_response.getHeader("x-amzn-requestid");
    return response;
}

class BedrockTransport final : public ai::bedrock::BedrockTransport
{
public:
    BedrockTransport(AWS::ServiceClient client_, const SecretString & api_key_)
        : client(std::move(client_)), api_key(api_key_)
    {
    }

    /// An exception - of the credentials provider, or the one that refuses a redirect - is left to the provider,
    /// which reports it with its message.
    ai::bedrock::TransportResponse send(const ai::bedrock::TransportRequest & request) override
    {
        AWS::HTTPRequest http_request = makeHTTPRequest(request);

        auto outcome = client.send(http_request);
        if (!outcome)
            return makeFailedResponse(outcome.error());

        auto response = makeSuccessfulResponse(*outcome);
        response.body = outcome->readBody();
        return response;
    }

    ai::bedrock::TransportResponse send_for_events(
        const ai::bedrock::TransportRequest & request,
        const EventHandler & on_event,
        const ContinueHandler & should_continue) override
    {
        AWS::HTTPRequest http_request = makeHTTPRequest(request);

        /// The request is sent again, as any other one, while it has no response: a response whose status is
        /// a success is returned before its body is read. Once the events are being read, nothing is repeated:
        /// another attempt would give out once more the events that the caller already has.
        auto outcome = client.send(http_request);
        if (!outcome)
            return makeFailedResponse(outcome.error());

        auto response = makeSuccessfulResponse(*outcome);
        if (!outcome->body)
            return response;

        /// A message is read as soon as all of it has arrived, so the caller gets an event without waiting for the
        /// next one. Whether to go on is asked between the messages: the wait for a message itself ends with
        /// the timeout of the request.
        AWS::EventStreamMessage message;
        while (should_continue() && AWS::readEventStreamMessage(*outcome->body, message))
        {
            const String & message_type = message.getHeader(":message-type");
            if (message_type == "event")
            {
                on_event(message.getHeader(":event-type"), message.payload);
            }
            else if (message_type == "exception" || message_type == "error")
            {
                /// An error that is modeled by the service has its name in `:exception-type` and its message
                /// in the JSON of the payload; any other one has them in the headers. It ends the stream.
                String name = message.getHeader(":error-code");
                if (name.empty())
                    name = message.getHeader(":exception-type");
                String error_message = message.getHeader(":error-message");
                if (error_message.empty())
                    error_message = getErrorMessage(message.payload);

                response.success = false;
                response.error_name = std::move(name);
                response.error_message = std::move(error_message);
                break;
            }
            /// A message of another type is skipped, as the AWS SDKs do.
        }

        return response;
    }

private:
    AWS::HTTPRequest makeHTTPRequest(const ai::bedrock::TransportRequest & request) const
    {
        AWS::HTTPRequest http_request = client.createRequest(
            request.method == ai::bedrock::TransportRequest::Method::kGet ? AWS::HTTPMethod::Get : AWS::HTTPMethod::Post);

        /// The endpoint can have a path of its own. A segment is escaped as a whole, the colon and the slash
        /// of a model identifier too: the ARN of an inference profile stays one segment.
        String path = http_request.path == "/" ? String{} : http_request.path;
        for (const auto & segment : request.path)
        {
            path += '/';
            path += AWS::encodeURIComponent(segment);
        }
        http_request.path = path.empty() ? "/" : path;

        for (const auto & [name, value] : request.query)
            http_request.query[name] = value;

        if (!request.body.empty())
        {
            http_request.setBody(request.body);
            http_request.setHeader("content-type", "application/json");
        }

        if (!api_key.empty())
        {
            /// The AWS SDKs do not send a bearer token over a connection without TLS either.
            if (http_request.scheme != "https")
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The API key of Amazon Bedrock is not sent over a connection without TLS, and the endpoint {} is not an `https` one",
                    client.getConfiguration().endpoint);

            String authorization = "Bearer ";
            authorization += std::string_view(api_key);
            http_request.setHeader("authorization", std::move(authorization));
        }

        return http_request;
    }

    const AWS::ServiceClient client;
    const SecretString api_key;
};

bool isTrue(const String & value)
{
    return Poco::toLower(value) == "true" || value == "1";
}

/// A setting of the AWS SDKs that is `true` or `false`: of the environment, or else of the profile.
bool getFlag(const char * environment_variable, const AWS::Profile & profile, std::string_view profile_setting)
{
    String value = AWS::getEnvironmentVariable(environment_variable);
    if (value.empty())
        value = profile.getValue(profile_setting);
    return Poco::toLower(value) == "true";
}

struct Partition
{
    std::string_view region_prefix;
    std::string_view dns_suffix;
    std::string_view dual_stack_dns_suffix;
};

/// The partitions of AWS: a partition is known by how the names of its Regions begin,
/// and the endpoints of its services are under its own domain names.
const Partition & getPartition(std::string_view region)
{
    static constexpr Partition partitions[]
    {
        {"cn-", "amazonaws.com.cn", "api.amazonwebservices.com.cn"},
        {"eusc-", "amazonaws.eu", "api.amazonwebservices.eu"},
        {"us-iso-", "c2s.ic.gov", "api.aws.ic.gov"},
        {"us-isob-", "sc2s.sgov.gov", "api.aws.scloud"},
        {"eu-isoe-", "cloud.adc-e.uk", "api.cloud-aws.adc-e.uk"},
        {"us-isof-", "csp.hci.ic.gov", "api.aws.hci.ic.gov"},
    };
    /// The commercial Regions, and the ones of AWS GovCloud.
    static constexpr Partition default_partition{"", "amazonaws.com", "api.aws"};

    for (const auto & partition : partitions)
        if (region.starts_with(partition.region_prefix))
            return partition;
    return default_partition;
}

/// The endpoint of a service of Bedrock in a Region, by the endpoint rules that the AWS SDKs have for it:
/// `service` is `bedrock-runtime` or `bedrock`.
String getRegionalEndpoint(std::string_view service, std::string_view region, bool use_fips, bool use_dual_stack)
{
    const auto & partition = getPartition(region);
    return fmt::format("https://{}{}.{}.{}",
        service, use_fips ? "-fips" : "", region, use_dual_stack ? partition.dual_stack_dns_suffix : partition.dns_suffix);
}

/// An endpoint that is given without a scheme is an `https` one, as for the AWS SDKs.
String withScheme(const String & endpoint)
{
    if (endpoint.starts_with("http://") || endpoint.starts_with("https://"))
        return endpoint;
    return "https://" + endpoint;
}

}

String getConfiguredBedrockEndpoint()
{
    if (isTrue(AWS::getEnvironmentVariable("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS")))
        return {};

    const auto files = AWS::getCachedProfileFiles();
    const AWS::Profile * profile = files->config.tryGetProfile(AWS::getProfileName());
    if (profile && isTrue(profile->getValue("ignore_configured_endpoint_urls")))
        return {};

    /// The endpoint of the service takes precedence over the one of all the services,
    /// and the environment takes precedence over the profile.
    if (String endpoint = AWS::getEnvironmentVariable("AWS_ENDPOINT_URL_BEDROCK"); !endpoint.empty())
        return endpoint;
    if (String endpoint = AWS::getEnvironmentVariable("AWS_ENDPOINT_URL"); !endpoint.empty())
        return endpoint;

    if (!profile)
        return {};

    if (const String & services_name = profile->getValue("services"); !services_name.empty())
    {
        if (auto it = files->config.services.find(services_name); it != files->config.services.end())
        {
            const String & endpoint = it->second.getValue(fmt::format("{}.endpoint_url", SIGNING_NAME));
            if (!endpoint.empty())
                return endpoint;
        }
    }

    return profile->getValue("endpoint_url");
}

ai::bedrock::BedrockTransports makeBedrockTransports(const BedrockTransportSettings & settings)
{
    /// A client that is given no credentials provider sends its requests unsigned.
    if (settings.api_key.empty() && !settings.credentials_provider)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The requests to Amazon Bedrock have neither an API key nor credentials to be signed with");

    /// The HTTP client of ClickHouse, with the filter of remote hosts of the process.
    auto http_configuration = S3::ClientFactory::instance().createClientConfiguration(
        settings.region,
        Context::getGlobalContextInstance()->getRemoteHostFilter(),
        /*s3_max_redirects=*/ 0,
        /*retry_strategy=*/ {},
        /*s3_slow_all_threads_after_network_error=*/ false,
        /*s3_slow_all_threads_after_retryable_error=*/ false,
        /*enable_s3_requests_logging=*/ false,
        HTTPConnectionGroupType::HTTP,
        /*opt_disk_name=*/ {},
        /*request_throttler=*/ {});

    http_configuration.connect_timeout_ms = static_cast<UInt64>(settings.connection_timeout.count());
    http_configuration.request_timeout_ms = static_cast<UInt64>(settings.request_timeout.count());

    /// A redirect is not followed. Amazon Bedrock answers at the endpoint that it is asked at, and a client that
    /// follows a redirect repeats the request, with its API key or its signed headers and with the conversation,
    /// at whatever address the answer names: another host, or a connection without TLS.
    http_configuration.follow_redirects = false;

    /// The adaptive timeouts cut the first attempt of a request short, at durations that are chosen for the requests
    /// of S3 (half a second for the response to a `GET`, 30 seconds for the one to a `POST`), and leave the rest
    /// to the retries. A model can take longer than that to answer: its request would be given up and sent again
    /// while the model still works on the first one.
    http_configuration.s3_use_adaptive_timeouts = false;

    /// The requests go to Bedrock directly, as the ones to the other AI providers do.
    http_configuration.per_request_configuration = {};
    http_configuration.error_report = {};

    auto http_client = std::make_shared<S3::PocoHTTPClient>(http_configuration);

    AWS::Profile profile = AWS::getCachedConfigProfile(AWS::getProfileName());
    bool use_fips = getFlag("AWS_USE_FIPS_ENDPOINT", profile, "use_fips_endpoint");
    const bool use_dual_stack = getFlag("AWS_USE_DUALSTACK_ENDPOINT", profile, "use_dualstack_endpoint");

    /// A Region can be named as its FIPS variant, which is not a Region of its own.
    std::string_view region = settings.region;
    if (region.starts_with("fips-"))
    {
        region.remove_prefix(5);
        use_fips = true;
    }
    else if (region.ends_with("-fips"))
    {
        region.remove_suffix(5);
        use_fips = true;
    }

    const String configured_endpoint = getConfiguredBedrockEndpoint();

    auto make_transport = [&](const String & endpoint_of_settings, std::string_view service)
    {
        AWS::ServiceClient::Configuration configuration;
        if (!endpoint_of_settings.empty())
            configuration.endpoint = withScheme(endpoint_of_settings);
        else if (!configured_endpoint.empty())
            configuration.endpoint = withScheme(configured_endpoint);
        else
            configuration.endpoint = getRegionalEndpoint(service, region, use_fips, use_dual_stack);

        configuration.signing.region = String(region);
        configuration.signing.service = SIGNING_NAME;
        configuration.error_parser = parseBedrockError;
        configuration.user_agent = http_configuration.user_agent;

        /// One identity for both services: the API key of Bedrock, or the credentials to sign the requests with.
        return std::make_shared<BedrockTransport>(
            AWS::ServiceClient(
                http_client,
                settings.api_key.empty() ? settings.credentials_provider : nullptr,
                std::make_shared<AWS::ExponentialRetryStrategy>(),
                std::move(configuration)),
            settings.api_key);
    };

    ai::bedrock::BedrockTransports transports;
    transports.region = settings.region;
    transports.runtime = make_transport(settings.runtime_endpoint, "bedrock-runtime");
    transports.control_plane = make_transport({}, "bedrock");
    return transports;
}

}

#endif
