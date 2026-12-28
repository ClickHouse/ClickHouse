#pragma once

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPHeaderEntries.h>
#include <Interpreters/Context_fwd.h>
#include <Poco/JSON/Object.h>
#include <Poco/Net/HTTPResponse.h>
#include <memory>
#include <optional>
#include <string_view>
#include <utility>

namespace DB
{

class AIProviderHTTPException : public Exception
{
public:
    AIProviderHTTPException(Poco::Net::HTTPResponse::HTTPStatus http_status_, PreformattedMessage msg);

    AIProviderHTTPException * clone() const override { return new AIProviderHTTPException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

    Poco::Net::HTTPResponse::HTTPStatus getHTTPStatus() const { return http_status; }

private:
    Poco::Net::HTTPResponse::HTTPStatus http_status;

    const char * name() const noexcept override { return "DB::AIProviderHTTPException"; }
    const char * className() const noexcept override { return "DB::AIProviderHTTPException"; }
};

/// Extra info sent with each request. Useful for debugging.
struct AIRequest
{
    /// Name of the AI SQL function that produced this request, e.g. "aiGenerate".
    String function_name;

    /// The current query id. Different on different shards of a distributed query.
    String query_id;

    /// The initial query id. Same on all shards of a distributed query, empty for a background mutation.
    String initial_query_id;
};

/** Parameters for a single AI chat completion request.
  *
  * Each row processed by an AI chat function produces one AIChatRequest.
  * The provider serializes it into the HTTP body format expected by the API.
  */
struct AIChatRequest : AIRequest
{
    /// Constant instruction that guides the model's behavior (persona, format, constraints).
    /// Sent as a system message (OpenAI) or top-level field (Anthropic).
    String system_prompt;

    /// The per-row input text — this is the actual content to process.
    String user_message;

    /// Optional pre-parsed JSON schema that constrains the model to return structured output.
    /// Parsed once per query in FunctionBaseAI::buildResponseFormat, shared across all rows.
    /// For OpenAI, sent as the `response_format` field — enforced via constrained decoding:
    ///   {"type": "json_schema", "json_schema": {"name": "result", "schema": {"type": "object", "properties": {...}}}}
    ///   https://platform.openai.com/docs/guides/structured-outputs
    /// For Anthropic, approximated via a tool-use pattern (see AnthropicProvider):
    ///   https://docs.anthropic.com/en/docs/build-with-claude/tool-use
    Poco::JSON::Object::Ptr response_format;

    /// Model identifier as specified in the named collection (e.g. "gpt-4o-mini", "claude-sonnet-4-20250514").
    String model;

    /// Controls randomness of the response. 0 = deterministic, higher = more creative.
    /// Accepted range depends on the provider (0-2 for OpenAI, 0-1 for Anthropic).
    /// Not sent when empty, so the provider's default applies.
    std::optional<float> temperature;

    /// Maximum number of tokens the model may generate in its response. This is a per-request limit, not a per-query limit.
    UInt64 max_tokens = 0;

    /// The `openai` provider sends `max_tokens` as `max_completion_tokens`. Anthropic ignores it.
    bool use_max_completion_tokens = false;
};

/// Canonical, provider-independent reason the model stopped generating. Each provider maps its
/// native vocabulary onto these values.
enum class FinishReason : UInt8
{
    Complete, /// Full answer produced: natural end, a stop sequence, or Anthropic structured-output `tool_use`.
    Truncated, /// Output was cut off by a token limit (`max_tokens` / `length` / context window exceeded).
    ContentFilter, /// The provider withheld or filtered the content.
    RequiresAction, /// Model stopped expecting the caller to act (run a tool / resume the turn), not a final answer
    Unknown, /// Unrecognized finish reason, potentially new reason introduced in API update.
};

/// Response from a single AI chat completion request. Returned by IAIProvider::call after parsing the provider's HTTP response.
struct AIResponse
{
    /// The generated text content from the model.
    String result;

    /// Total input tokens, including cache reads and writes. Used for quota tracking.
    UInt64 input_tokens = 0;

    /// Number of tokens in the generated output, as reported by the provider. Used for quota tracking.
    UInt64 output_tokens = 0;

    /// Input tokens read from or written to the provider's prompt cache. Subsets of `input_tokens`.
    UInt64 cache_read_tokens = 0;
    UInt64 cache_write_tokens = 0;

    /// Canonical reason the model stopped generating, normalized from the provider's native value.
    FinishReason finish_reason = FinishReason::Complete;

    /// The provider's raw native reason string, kept verbatim for diagnostics in error messages.
    String raw_finish_reason;
};

/** Parameters for a single AI embedding request.
  *
  * Embedding APIs typically accept multiple inputs per call, so inputs is a vector.
  * The provider serializes it into the HTTP body format expected by the API.
  */
struct AIEmbeddingRequest : AIRequest
{
    /// Texts to embed. Providers send these in a single batched HTTP request.
    VectorWithMemoryTracking<String> inputs;

    /// Model identifier as specified in the named collection (e.g. "text-embedding-3-small").
    String model;

    /// Optional target dimensionality for the output vectors. 0 means use the model's native size.
    /// Supported by OpenAI's `text-embedding-3-*` models; providers that ignore it return the native size.
    UInt64 dimensions = 0;
};

/// Response from a single embedding request. `embeddings` is aligned 1:1 with `AIEmbeddingRequest::inputs`.
struct AIEmbeddingResponse
{
    /// One vector per input, in the same order as `AIEmbeddingRequest::inputs`.
    VectorWithMemoryTracking<VectorWithMemoryTracking<Float32>> embeddings;

    /// Number of tokens in the input, as reported by the provider. Used for quota tracking.
    UInt64 input_tokens = 0;

    /// Always 0: embedding endpoints produce no output tokens.
    static constexpr UInt64 output_tokens = 0;
};

/** Abstract interface for AI provider HTTP clients.
  *
  * Each provider (OpenAI, Anthropic, etc.) implements this interface to handle
  * the provider-specific HTTP request/response format. The provider is created
  * once per query via createAIProvider and reused for all rows.
  */
class IAIProvider
{
public:
    explicit IAIProvider(HTTPHeaderEntries custom_headers_ = {})
        : custom_headers(std::move(custom_headers_))
    {
    }
    virtual ~IAIProvider() = default;

    /// Send a chat completion request. Replaces the contents of `response`, filling the token counts
    /// before the payload is validated: so a failed request can still update token counts.
    virtual void call(const AIChatRequest & ai_request, const ConnectionTimeouts & timeouts, AIResponse & response) = 0;

    /// Provider-specific headers (credentials, API version) sent with every request.
    [[nodiscard]] virtual HTTPHeaderEntries getHeaders() const = 0;

    /// Whether this provider exposes an embeddings endpoint.
    [[nodiscard]] virtual bool supportsEmbeddings() const { return false; }

    /// Send an embedding request. Only valid when `supportsEmbeddings()` is true. Replaces the contents of
    /// `response`, filling `input_tokens` before the payload is validated: so a failed request can still update token counts
    virtual void embed(
        const AIEmbeddingRequest & ai_embedding_request, const ConnectionTimeouts & timeouts, AIEmbeddingResponse & response);

protected:
    /// Format a remote error without exposing configured credentials.
    [[nodiscard]] String formatProviderError(int status_code, const String & response_body, std::string_view api_key) const;

    /// Reject ambiguous, case-insensitive duplicates instead of silently replacing authentication.
    [[nodiscard]] HTTPHeaderEntries addCustomHeaders(HTTPHeaderEntries headers) const;

private:
    const HTTPHeaderEntries custom_headers;
};

using AIProviderPtr = std::unique_ptr<IAIProvider>;

/// Also validates the provider's headers with `HTTPHeaderFilter`.
AIProviderPtr createAIProvider(
    const ContextPtr & context,
    const String & provider_name,
    const String & endpoint,
    std::string_view api_key,
    const String & api_version,
    HTTPHeaderEntries custom_headers);

/// Replace control characters (including `\t \n \r`) with spaces.
/// Needed to block provider-controlled text from forging log lines or corrupt a terminal when embedded in a logged exception.
String sanitize(std::string_view input);

}
