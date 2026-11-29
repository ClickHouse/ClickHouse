#include <Functions/AI/AnthropicProvider.h>
#include <Functions/AI/IAIProvider.h>
#include <Functions/AI/OpenAIProvider.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>

#include <limits>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int NOT_IMPLEMENTED;
extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

String sanitize(std::string_view input)
{
    String output;
    output.reserve(input.size());
    for (unsigned char ch : input)
        output.push_back((ch < 0x20 || ch == 0x7F) ? ' ' : static_cast<char>(ch));
    return output;
}

/// Prefers the structured `error.message`/`error.type` fields, falling back to the first 256
/// bytes of the body. Every part is drawn from the (external) response, so control characters are
/// replaced with spaces to stop the endpoint from forging log lines or corrupting a terminal.
String formatProviderError(int status_code, const String & response_body)
{
    try
    {
        Poco::JSON::Parser err_parser;
        auto err_json = err_parser.parse(response_body);
        auto err_obj = err_json.extract<Poco::JSON::Object::Ptr>();
        if (err_obj && err_obj->has("error"))
        {
            auto err = err_obj->getObject("error");
            if (err)
            {
                String msg = err->optValue<String>("message", "");
                String type = err->optValue<String>("type", "");
                if (!msg.empty())
                    return fmt::format("HTTP {} [{}]: {}", status_code, sanitize(type), sanitize(msg));
            }
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: fall through to the raw-body branch below.
    {
    }

    constexpr size_t max_len = 256;
    const std::string_view snippet = std::string_view(response_body).substr(0, max_len);
    return fmt::format("HTTP {}: {}", status_code, sanitize(snippet));
}

AIProviderHTTPException::AIProviderHTTPException(Poco::Net::HTTPResponse::HTTPStatus http_status_, PreformattedMessage msg)
    : Exception(std::move(msg), ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER)
    , http_status(http_status_)
{
}

namespace
{

bool hasTokenCount(const Poco::JSON::Object::Ptr & usage, const String & name)
{
    const auto value = usage->get(name);
    return value.isInteger() && (!value.isSigned() || value.convert<Int64>() >= 0);
}

}

void readAIResponseUsage(const Poco::JSON::Object::Ptr & object, AIResponse & response, bool anthropic)
{
    if (!object)
        return;
    auto usage = object->getObject("usage");
    if (!usage)
        return;
    const String input_key = anthropic ? "input_tokens" : "prompt_tokens";
    const String output_key = anthropic ? "output_tokens" : "completion_tokens";
    response.input_tokens = usage->optValue<UInt64>(input_key, 0);
    response.output_tokens = usage->optValue<UInt64>(output_key, 0);
    response.usage_known = hasTokenCount(usage, input_key) && hasTokenCount(usage, output_key);
    if (anthropic)
    {
        response.cache_read_tokens = usage->optValue<UInt64>("cache_read_input_tokens", 0);
        response.cache_write_tokens = usage->optValue<UInt64>("cache_creation_input_tokens", 0);
        response.usage_known &= (!usage->has("cache_read_input_tokens") || hasTokenCount(usage, "cache_read_input_tokens"))
            && (!usage->has("cache_creation_input_tokens") || hasTokenCount(usage, "cache_creation_input_tokens"));
        const UInt128 total = UInt128(response.input_tokens) + response.cache_read_tokens + response.cache_write_tokens;
        const auto maximum = std::numeric_limits<UInt64>::max();
        response.usage_known &= total <= maximum;
        response.input_tokens = total <= maximum ? static_cast<UInt64>(total) : maximum;
    }
    else if (const auto details = usage->getObject("prompt_tokens_details"))
        response.cache_read_tokens = details->optValue<UInt64>("cached_tokens", 0);
}

void readAIErrorResponseUsage(const String & body, AIResponse & response, bool anthropic)
{
    try
    {
        auto parsed = Poco::JSON::Parser().parse(body);
        readAIResponseUsage(parsed.extract<Poco::JSON::Object::Ptr>(), response, anthropic);
    }
    catch (const Poco::OutOfMemoryException &)
    {
        throw;
    }
    catch (const Poco::Exception &)
    {
        /// A non-JSON or malformed error has unknown usage; preserve the HTTP failure.
        response.usage_known = false;
    }
}

void IAIProvider::embed(
    const AIEmbeddingRequest & /*ai_embedding_request*/, const ConnectionTimeouts & /*timeouts*/, AIEmbeddingResponse & /*response*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This AI provider does not support embeddings");
}

AIProviderPtr createAIProvider(
    const ContextPtr & context, const String & provider_name, const String & endpoint, std::string_view api_key, const String & api_version)
{
    AIProviderPtr provider;
    if (provider_name == "openai" || provider_name == "huggingface" || provider_name == "tei")
        provider = std::make_unique<OpenAIProvider>(endpoint, api_key);
    else if (provider_name == "anthropic")
        provider = std::make_unique<AnthropicProvider>(endpoint, api_key, api_version);
    else
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "Unknown AI provider '{}'. Supported: 'openai', 'anthropic', 'huggingface', 'tei'", provider_name);

    /// Rejects forbidden headers and CR/LF in values (the key comes from a named collection).
    auto headers = provider->getHeaders();
    context->getHTTPHeaderFilter().checkHeaders(headers);
    return provider;
}

}
