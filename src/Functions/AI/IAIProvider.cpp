#include <Functions/AI/AnthropicProvider.h>
#include <Functions/AI/CohereProvider.h>
#include <Functions/AI/IAIProvider.h>
#include <Functions/AI/OpenAIProvider.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/HiddenSecret.h>
#include <Common/StringUtils.h>

#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Object.h>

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
/// replaced with spaces to stop the endpoint from forging log lines or corrupting a terminal. The API key
/// is hidden.
String formatProviderError(int status_code, String response_body, std::string_view api_key)
{
    /// An endpoint can quote the key it rejected.
    replaceAll(response_body, api_key, HIDDEN_SECRET);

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
                /// Decoded, the fields can show the key that a JSON escape hid from the replacement above.
                replaceAll(msg, api_key, HIDDEN_SECRET);
                replaceAll(type, api_key, HIDDEN_SECRET);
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

void IAIProvider::call(const AIChatRequest & /*ai_request*/, const ConnectionTimeouts & /*timeouts*/, AIResponse & /*response*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This AI provider does not support chat completions");
}

void IAIProvider::embed(
    const AIEmbeddingRequest & /*ai_embedding_request*/, const ConnectionTimeouts & /*timeouts*/, AIEmbeddingResponse & /*response*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This AI provider does not support embeddings");
}

void IAIProvider::rerank(
    const AIRerankRequest & /*ai_rerank_request*/, const ConnectionTimeouts & /*timeouts*/, AIRerankResponse & /*response*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This AI provider does not support reranking");
}

AIProviderPtr createAIProvider(
    const ContextPtr & context, const String & provider_name, const String & endpoint, std::string_view api_key, const String & api_version)
{
    AIProviderPtr provider;
    if (provider_name == "openai")
        provider = std::make_unique<OpenAIProvider>(endpoint, api_key);
    else if (provider_name == "anthropic")
        provider = std::make_unique<AnthropicProvider>(endpoint, api_key, api_version);
    else if (provider_name == "cohere")
        provider = std::make_unique<CohereProvider>(endpoint, api_key);
    else
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Unknown AI provider '{}'. Supported: 'openai', 'anthropic', 'cohere'", provider_name);

    /// Rejects forbidden headers and CR/LF in values (the key comes from a named collection).
    auto headers = provider->getHeaders();
    context->getHTTPHeaderFilter().checkHeaders(headers);
    return provider;
}

}
