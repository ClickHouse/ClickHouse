#include <Functions/AI/AnthropicProvider.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>

#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Object.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int MALFORMED_AI_PROVIDER_RESPONSE;
}

static constexpr auto DEFAULT_ANTHROPIC_API_VERSION = "2023-06-01";

AnthropicProvider::AnthropicProvider(
    const String & endpoint_, std::string_view api_key_, const String & api_version_, HTTPHeaderEntries custom_headers_)
    : IAIProvider(std::move(custom_headers_))
    , endpoint(endpoint_)
    , api_key(api_key_)
    , api_version(api_version_.empty() ? DEFAULT_ANTHROPIC_API_VERSION : api_version_)
    , uri(endpoint_)
{
    /// Currently support only a single API version
    if (api_version != DEFAULT_ANTHROPIC_API_VERSION)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unsupported Anthropic API version. Supported: '{}'", DEFAULT_ANTHROPIC_API_VERSION);
}

HTTPHeaderEntries AnthropicProvider::getHeaders() const
{
    HTTPHeaderEntries headers;
    if (!api_key.empty()) /// not all providers need API key
        headers.emplace_back("x-api-key", api_key);
    headers.emplace_back("anthropic-version", api_version);
    return addCustomHeaders(std::move(headers));
}

void AnthropicProvider::call(const AIChatRequest & ai_request, const ConnectionTimeouts & timeouts, AIResponse & response)
{
    response = {};

    Poco::JSON::Object::Ptr root = new Poco::JSON::Object;
    root->set("model", ai_request.model);
    if (ai_request.temperature)
        root->set("temperature", *ai_request.temperature);
    root->set("max_tokens", static_cast<Int64>(ai_request.max_tokens));

    if (!ai_request.system_prompt.empty())
        root->set("system", ai_request.system_prompt);

    Poco::JSON::Array::Ptr messages = new Poco::JSON::Array;
    Poco::JSON::Object::Ptr user_msg = new Poco::JSON::Object;
    user_msg->set("role", "user");
    user_msg->set("content", ai_request.user_message);
    messages->add(user_msg);
    root->set("messages", messages);

    if (ai_request.response_format)
    {
        Poco::JSON::Array::Ptr tools_array = new Poco::JSON::Array;

        Poco::JSON::Object::Ptr tool = new Poco::JSON::Object;
        tool->set("name", "structured_output");
        tool->set("description", "Return the result in the specified format");

        if (ai_request.response_format->has("json_schema"))
        {
            auto json_schema = ai_request.response_format->getObject("json_schema");
            if (json_schema->has("schema"))
                tool->set("input_schema", json_schema->getObject("schema"));
        }

        tools_array->add(tool);
        root->set("tools", tools_array);

        Poco::JSON::Object::Ptr tool_choice = new Poco::JSON::Object;
        tool_choice->set("type", "tool");
        tool_choice->set("name", "structured_output");
        root->set("tool_choice", tool_choice);
    }

    std::ostringstream body_stream; /// STYLE_CHECK_ALLOW_STD_STRING_STREAM
    root->stringify(body_stream);
    String body = std::move(body_stream).str();

    auto session = makeHTTPSession(HTTPConnectionGroupType::HTTP, uri, timeouts, ProxyConfiguration{});

    Poco::Net::HTTPRequest http_request(Poco::Net::HTTPRequest::HTTP_POST, uri.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
    http_request.setContentType("application/json");
    for (const auto & header : getHeaders())
        http_request.set(header.name, String(header.value));
    http_request.setContentLength(body.size());

    auto request_body = sendHTTPRequest(*session, http_request);
    writeString(body, *request_body);
    request_body->finalize();

    Poco::Net::HTTPResponse http_response;
    auto response_stream = receiveHTTPResponse(*session, http_response);

    String response_body;
    readStringUntilEOF(response_body, *response_stream);

    auto status = http_response.getStatus();
    if (status != Poco::Net::HTTPResponse::HTTP_OK)
    {
        throw AIProviderHTTPException(
            status,
            PreformattedMessage::create("Anthropic provider error: {}", formatProviderError(static_cast<int>(status), response_body, api_key)));
    }

    Poco::JSON::Parser parser;
    auto json_result = parser.parse(response_body);
    const auto & json_obj = json_result.extract<Poco::JSON::Object::Ptr>();

    /// A malformed body was still charged for, so read the usage before the checks below can throw.
    if (json_obj->has("usage"))
    {
        auto usage = json_obj->getObject("usage");
        if (usage)
        {
            response.input_tokens = usage->optValue<UInt64>("input_tokens", 0);
            response.output_tokens = usage->optValue<UInt64>("output_tokens", 0);
            response.cache_read_tokens = usage->optValue<UInt64>("cache_read_input_tokens", 0);
            response.cache_write_tokens = usage->optValue<UInt64>("cache_creation_input_tokens", 0);

            /// Anthropic reports uncached input separately from cache reads and writes.
            response.input_tokens += response.cache_read_tokens + response.cache_write_tokens;
        }
    }

    /** Map Anthropic's `stop_reason` onto the canonical `FinishReason`.
      *
      * `end_turn` and `stop_sequence` are complete answers, an absent field defaults to `end_turn`.
      *
      * `tool_use` is complete only when we explicitly require a `structured_output` JSON response,
      * otherwise it is mapped to `RequiresAction` and is rejected because it means the response is
      * incomplete and the model is requesting a tool use.
      *
      * Only a token/context limit counts as truncation.
      */
    response.raw_finish_reason = json_obj->optValue<String>("stop_reason", "end_turn");
    const bool forced_structured_output = !ai_request.response_format.isNull();
    if (response.raw_finish_reason == "end_turn" || response.raw_finish_reason == "stop_sequence")
        response.finish_reason = FinishReason::Complete;
    else if (response.raw_finish_reason == "tool_use")
        response.finish_reason = forced_structured_output ? FinishReason::Complete : FinishReason::RequiresAction;
    else if (response.raw_finish_reason == "max_tokens" || response.raw_finish_reason == "model_context_window_exceeded")
        response.finish_reason = FinishReason::Truncated;
    else if (response.raw_finish_reason == "refusal")
        response.finish_reason = FinishReason::ContentFilter;
    else if (response.raw_finish_reason == "pause_turn")
        response.finish_reason = FinishReason::RequiresAction;
    else
        response.finish_reason = FinishReason::Unknown;

    auto content = json_obj->getArray("content");
    if (!content)
        throw Exception(ErrorCodes::MALFORMED_AI_PROVIDER_RESPONSE,
            "Anthropic response is missing 'content' array");

    for (unsigned i = 0; i < content->size(); ++i)
    {
        auto block = content->getObject(i);
        if (!block)
            throw Exception(ErrorCodes::MALFORMED_AI_PROVIDER_RESPONSE,
                "Anthropic response 'content' does not contain output");
        String type = block->optValue<String>("type", "");
        if (type == "text")
        {
            response.result = block->optValue<String>("text", "");
            break;
        }
        else if (type == "tool_use")
        {
            auto input = block->getObject("input");
            if (!input)
                throw Exception(ErrorCodes::MALFORMED_AI_PROVIDER_RESPONSE,
                    "Anthropic response output is missing for tool_use block");
            std::ostringstream ss; /// STYLE_CHECK_ALLOW_STD_STRING_STREAM
            input->stringify(ss);
            response.result = ss.str();
            break;
        }
    }
}

}
