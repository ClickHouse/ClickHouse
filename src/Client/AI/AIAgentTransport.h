#pragma once

#include <functional>
#include <string>
#include <vector>
#include <Client/AI/AIConfiguration.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Names.h>
#include <base/types.h>
#include <ai/ai.h>

namespace DB
{

/// Executes a query internally (without displaying it to the user) and returns the result
/// formatted as tab-separated text with a header line. Throws on error.
/// `params` are query parameters referenced from the query text as {name:Type}.
using InternalQueryExecutor = std::function<String(const String & query, const NameToNameMap & params)>;

/// Executes a query internally and returns the first cell of the result as a raw, unescaped
/// string (empty when there are no rows). Used where the value is free-form text with its own
/// newlines - the model response of `aiGenerate`, or a pre-rendered documentation blob - that
/// TSV escaping would mangle. Throws on error.
using ScalarQueryExecutor = std::function<String(const String & query, const NameToNameMap & params)>;

/// The result of one model step of the agent loop: the assistant's visible text
/// and the tool calls it requested (not executed yet).
struct AIAgentStep
{
    String text;
    std::vector<ai::ToolCall> tool_calls;
    String error; /// non-empty when the step failed
    ai::Usage usage;

    /// The model stopped because its output reached the limit of a call (`ai.max_tokens`), not
    /// because it was done. A tool call that the output ends in is incomplete, with whatever of
    /// its arguments was written by then, or is missing altogether, so the agent runs no tool of
    /// such a step: the calls that are complete are a part of what the model asked for.
    bool truncated = false;

    /// The turn of the model as the client of its provider returned it, when it has parts that
    /// only the provider understands. With the OpenAI Responses API these are the `reasoning`
    /// items, which the API wants back, in their places, with the results of the tool calls they
    /// led to, and the phase of a message (a preamble before the calls, or the answer), which
    /// comes right before the text of the message and goes back with it. The texts of the turn
    /// make up `text`. Empty when the turn has no such parts: `text` and `tool_calls` say all of
    /// it then.
    ai::MessageContent provider_turn;

    [[nodiscard]] bool ok() const { return error.empty(); }
};

/// The names of the models of a backend.
using AIModelList = VectorWithMemoryTracking<String>;

/// A backend that can run one step of the agent conversation:
/// send the conversation to a model and get back text and tool calls.
class IAIAgentTransport
{
public:
    virtual ~IAIAgentTransport() = default;

    virtual AIAgentStep step(const String & system_prompt, const ai::Messages & messages, const ai::ToolSet & tools) = 0;

    /// Human-readable description of the backend, e.g. `anthropic (claude-sonnet-4-5)`.
    [[nodiscard]] virtual String description() const = 0;

    /// The model that answers. Empty when it is not chosen here: the backend has a default of its own.
    [[nodiscard]] virtual String getModel() const = 0;

    /// Let another model answer, from the next step on. The name is not checked: the backend
    /// reports a model it does not have when it is asked.
    virtual void setModel(const String & model_) = 0;

    /// The models that can be chosen, in the order the backend lists them. Throws if the backend
    /// cannot list them.
    [[nodiscard]] virtual AIModelList listModels() = 0;

    /// Whether what only the provider understands of a turn (`AIAgentStep::provider_turn`) is
    /// valid only while everything that the turn was made from is sent back as it was: the system
    /// prompt, the tools, and the messages before the turn. The agent then gives these parts up
    /// before it changes any of that (see `AIAgent::forgetProviderParts`).
    [[nodiscard]] virtual bool bindsReasoningToConversation() const { return false; }
};

/// Talks to an AI provider directly through the ai-sdk-cpp client, using native tool calling.
class AIClientTransport : public IAIAgentTransport
{
public:
    /// Creates the client again, with a credential that is asked for again.
    using ClientRefresher = std::function<ai::Client()>;

    /// `base_url_` is where the requests go when it is not the default endpoint of the provider.
    /// `refresh_client_` is set when the credential is printed by a command (see
    /// `AIConfiguration::api_key_command`), which is the only credential that can be renewed.
    AIClientTransport(ai::Client client_, const AIConfiguration & config_, String base_url_ = {}, ClientRefresher refresh_client_ = {});

    AIAgentStep step(const String & system_prompt, const ai::Messages & messages, const ai::ToolSet & tools) override;
    [[nodiscard]] String description() const override;
    [[nodiscard]] String getModel() const override { return model; }
    void setModel(const String & model_) override { model = model_; }
    /// Asks the provider (`GET /v1/models`) which models it serves to the credential.
    [[nodiscard]] AIModelList listModels() override;
    [[nodiscard]] bool bindsReasoningToConversation() const override;

    /// Whether the error of a model call says that the provider did not accept the credential.
    /// The SDK reports a failed request as a text, with the body of the response in it and
    /// without the status code, so this looks for what the providers write there. Exposed for tests.
    static bool isAuthenticationError(std::string_view error);

    /// Whether the error of a model call says that the provider does not serve the model to the
    /// credential: there is no such model (it was retired, the name is wrong), or the account has
    /// no access to it. Another model has to be chosen then. Exposed for tests.
    static bool isModelUnavailableError(std::string_view error);

    /// The error of a provider without the stack trace at its end. The HTTP client that
    /// ClickHouse gives to the AWS SDK reports a request that was not made - the host name of a
    /// Region that does not exist is not resolved - as the message of its exception together
    /// with the stack trace, and the `bedrock` provider passes it on. Exposed for tests.
    static String withoutStackTrace(String error);

    /// Whether a reply ended at the limit of the output (`ai.max_tokens`) and not where the model
    /// meant it to. `finish_reason` is what the SDK reports, and `provider_response` is the
    /// response of the provider as it came, which the SDK keeps. The finish reason is not enough:
    /// the OpenAI Responses API and the Gemini API return the tool calls that are complete before
    /// the place where the reply was cut, and the SDK then drops the call that is cut and reports
    /// a reply that ends in tool calls, because its own tool loop goes on with them. Run as they
    /// are, they would be a part of what the model asked for, taken for all of it. Exposed for tests.
    static bool replyWasCutOff(ai::FinishReason finish_reason, std::string_view provider_response);

    /// Whether a model name can be shown in a terminal as it is and offered for a choice: the
    /// names come from whatever answers at the address of the provider. A name with anything
    /// that `AIAgentDisplay::sanitizeForTerminal` drops - an ASCII control, a C1 control, a byte
    /// that belongs to no character - is not such a name.
    static bool isPresentableModelName(std::string_view name);

private:
    AIAgentStep generate(const String & system_prompt, const ai::Messages & messages, const ai::ToolSet & tools);

    ai::Client client;
    AIConfiguration config;
    String model;
    String base_url;
    ClientRefresher refresh_client;

    /// A model call has failed since the credential was last asked for. The error may have been
    /// about the credential without being recognized as such, so the next call asks for the
    /// credential again first: a credential that has expired cannot keep the agent failing.
    bool credential_may_be_stale = false;
};

/// Uses the `aiGenerate` function of the connected server (or of clickhouse-local) as the
/// model backend when no client-side AI provider is configured. Tool calling is implemented
/// as a text protocol on top of plain text generation: the conversation is rendered into a
/// single prompt, and tool calls are parsed back from the `<tool_call-TOKEN>...</tool_call-TOKEN>`
/// blocks of the response, where `TOKEN` is a random token of the conversation.
class AIServerFunctionTransport : public IAIAgentTransport
{
public:
    AIServerFunctionTransport(ScalarQueryExecutor executor_, const AIConfiguration & config_);

    /// Whether the connected server has the `aiGenerate` function enabled (the
    /// `allow_ai_functions` setting, named `allow_experimental_ai_functions` on older servers)
    /// together with default credentials for it (a non-empty
    /// `ai_function_text_default_credentials` setting).
    static bool isAvailable(const ScalarQueryExecutor & executor);

    AIAgentStep step(const String & system_prompt, const ai::Messages & messages, const ai::ToolSet & tools) override;
    [[nodiscard]] String description() const override;
    /// The model that `aiGenerate` is asked for. When it is not set, the function uses the model
    /// of its default credentials on the server.
    [[nodiscard]] String getModel() const override { return config.model; }
    void setModel(const String & model_) override { config.model = model_; }
    /// The function has no way to list the models of the provider behind it.
    [[nodiscard]] AIModelList listModels() override;

    /// The name the agent recognizes to report a malformed tool call block back to the model.
    static constexpr auto malformed_tool_call_name = "__malformed_tool_call__";

    /// Render the conversation and the tool protocol into plain text. Exposed for tests.
    ///
    /// `call_token` is the token of the conversation (see the member of the same name): the tags
    /// of a tool call are written with it, `<tool_call-TOKEN>` and `</tool_call-TOKEN>`. The
    /// transport always passes its own. With an empty one the tags are bare, which is how the
    /// tests of the format of the transcript write them.
    static String renderSystemPrompt(const String & system_prompt, const ai::ToolSet & tools, std::string_view call_token = {});
    static String renderConversation(const ai::Messages & messages, std::string_view call_token = {});

    /// One message of the transcript, with everything the transport did not write itself quoted.
    static String renderMessage(const ai::Message & message, std::string_view call_token = {});

    /// The same transcript held to `max_bytes`, by giving up whole messages rather than raw bytes
    /// off the front: the question of the current turn is kept (cut down to half of the budget if
    /// it is oversized on its own), and the newest steps of the turn fill what is left. Exposed
    /// for tests.
    static String renderConversationWithinBudget(const ai::Messages & messages, size_t max_bytes, std::string_view call_token = {});

    /// Extract the assistant text and the tool calls from a model response. Malformed
    /// tool call blocks are turned into calls of `malformed_tool_call_name`, so the error
    /// is reported back to the model instead of being silently dropped. Only a block whose tags
    /// carry `call_token` is a call: any other one, a bare `<tool_call>` block included, is a part
    /// of the text. Exposed for tests.
    static AIAgentStep parseResponse(const String & response, size_t & call_id_counter, std::string_view call_token = {});

private:
    ScalarQueryExecutor executor;
    AIConfiguration config;
    size_t call_id_counter = 1;

    /// The model answers with text, and a tool call is a block of that text. So whatever the model
    /// writes in the form of a block would be a call, also when it is not meant as one: an example
    /// of the syntax the user asked to see, or a block from a query result that the model repeats.
    /// The tools that need no confirmation would run from it. So the tags of a call carry a token,
    /// random for every conversation, that appears only in the system prompt and in the calls of
    /// the earlier turns of the transcript: a text that does not come from the prompt cannot have
    /// it, and the model is told to write a block it only shows without it.
    String call_token;
};

}
