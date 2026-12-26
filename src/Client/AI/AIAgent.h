#pragma once

#include <memory>
#include <Client/AI/AIAgentDisplay.h>
#include <Client/AI/AIAgentTools.h>
#include <Client/AI/AIAgentTransport.h>
#include <Client/AI/AIConfiguration.h>
#include <Client/AI/QueryContextBuffer.h>

namespace DB
{

/// The AI agent embedded into the interactive client (the `?` and `??` commands):
/// a conversation loop between the user, a model backend (an API provider or the
/// server-side `aiGenerate` function) and tools operating on the user's connection.
/// The conversation persists across invocations within the client session.
class AIAgent
{
public:
    AIAgent(
        const AIConfiguration & config_,
        std::unique_ptr<IAIAgentTransport> transport_,
        const AIAgentHooks & hooks_,
        std::shared_ptr<QueryContextBuffer> query_context_,
        WriteBuffer & output_stream,
        bool use_colors,
        int terminal_fd,
        AISkills skills_ = {});

    /// Run one turn of the conversation. `about_query_seqno` is the sequence number of the entry
    /// of the recent queries (see `QueryContextBuffer`) that the question is about, when it is
    /// about one (`? fix`), and 0 otherwise. That entry is shown to the model together with the
    /// question even when an earlier question of the conversation has shown it already.
    void chat(const String & user_text, UInt64 about_query_seqno = 0);

    /// Go on with the turn that a failed model call has ended, without asking the question again:
    /// for when what made the call fail was changed (see `setModel`).
    void retry();

    /// The error of the model call that ended the last turn, if one did.
    [[nodiscard]] const String & lastError() const { return last_error; }

    /// The model that answers (see `IAIAgentTransport`). Another one keeps the conversation.
    [[nodiscard]] String getModel() const { return transport->getModel(); }
    void setModel(const String & model);
    [[nodiscard]] AIModelList listModels() { return transport->listModels(); }

    /// Forget the conversation.
    void reset();

    /// A short status line for the bare `?` command.
    [[nodiscard]] String status() const;

    /// What answers the questions, e.g. `anthropic (claude-sonnet-4-5)`, for the user to read.
    /// The name of the model may be one that the provider has listed, and the address comes from
    /// a configuration or from the environment, so the text is made safe for a terminal.
    [[nodiscard]] String backend() const { return AIAgentDisplay::sanitizeForTerminal(transport->description()); }

    [[nodiscard]] bool schemaAccessEnabled() const { return config.enable_schema_access; }

    /// The skills that the model can use (see `AISkills`).
    [[nodiscard]] const AISkills & getSkills() const { return skills; }

private:
    AIConfiguration config;
    std::unique_ptr<IAIAgentTransport> transport;
    AIAgentHooks hooks;
    AISkills skills;
    ai::ToolSet tools;
    std::shared_ptr<QueryContextBuffer> query_context;
    AIAgentDisplay display;

    ai::Messages messages;
    UInt64 last_seen_seqno = 0;
    size_t used_prompt_tokens = 0;
    size_t used_completion_tokens = 0;
    String last_error;

    /// Whether `read_query_log` is currently offered to the model. The tool set is rebuilt when
    /// the session state stops or starts allowing it.
    bool query_log_access_enabled = true;

    /// Whether a reply of the model was cut off at the limit of its output in the running turn.
    /// The model is told so with every later call of the turn (see `systemPrompt`).
    bool reply_was_cut_off = false;

    /// How many replies of one turn may be cut off at the limit of the output before the turn
    /// stops. Every such reply is paid for in full and thrown away, and a model that does not
    /// make its replies shorter when it is told to is not going to after another one.
    static constexpr size_t max_cut_off_replies_per_turn = 3;

    /// The system prompt and the tools of the last model call (see `conversationFrame`), kept for
    /// a provider that ties the reasoning of a turn to them.
    String sent_frame;

    /// Whether the session was replaced under the running turn (see `AIAgentHooks`), in which case
    /// the user is told that the turn stops here.
    bool stopTurnIfSessionWasReplaced();

    /// The steps of a turn: the model is called until it answers without asking for a tool.
    void runTurn();

    /// The history must not grow without a bound: old turns are dropped from the front, and the
    /// tool results of a turn that is over the budget on its own are elided. Both caps matter:
    /// the message count bounds the number of turns, and the byte budget bounds the prompt
    /// itself - a few large tool results (a query log read, a documentation article) would
    /// outgrow the context window of the provider long before the count cap.
    static constexpr size_t max_history_messages = 80;
    static constexpr size_t max_history_bytes = 256 * 1024;

    /// A single stored tool result is truncated to this size, so that one oversized result
    /// cannot displace the whole rest of the conversation from the byte budget.
    static constexpr size_t max_tool_result_bytes = 32 * 1024;

    /// The same, for what the model itself writes in one step: its text and each of the string
    /// arguments of its tool calls. A `run_query` may carry a large statement (inline data, a
    /// long `IN` list) and a step may be preceded by a long preamble, and neither is reachable by
    /// dropping turns, by eliding tool results or by cutting the question.
    static constexpr size_t max_assistant_step_bytes = 32 * 1024;

    /// The recent-query context prepended to the question of a turn is held to a budget of its
    /// own. It shares the user message with the question, and `truncateCurrentQuestion` keeps the
    /// beginning of that message, so without a cap of its own an oversized block would survive
    /// and the question behind it would be the part that is cut - and the question is the one
    /// thing of the turn the model cannot do without. The block is only background, and it is
    /// reachable: `QueryContextBuffer` holds about 150 KiB and escaping it for the prompt can
    /// expand a byte fivefold.
    static constexpr size_t max_recent_context_bytes = 32 * 1024;

    [[nodiscard]] String systemPrompt() const;
    void refreshToolSet();
    void pushUserMessage(const String & text);

    /// What a model call is made with besides the messages: the system prompt, and what the
    /// provider gets of every tool. Two calls with the same frame differ in the messages only.
    [[nodiscard]] String conversationFrame(const String & system_prompt) const;

    /// Remove from the conversation what only the provider understands (`AIAgentStep::provider_turn`).
    /// The conversation is whole without these parts: they add nothing to the text, the tool calls
    /// and their results.
    ///
    /// Besides a change of the model, this is what the agent does before it changes anything that
    /// it has already sent to a provider that ties the reasoning of a turn to the conversation
    /// (see `IAIAgentTransport::bindsReasoningToConversation`): a turn that is dropped or cut to
    /// fit the size budget, another system prompt, another set of tools. Every block of reasoning
    /// after such a change is invalid, and a request that carries one can be refused, so all of
    /// them go, which is a change that the provider accepts: the model goes on from the text, the
    /// calls and the results. The reasoning that it writes from then on is made from the
    /// conversation as it is now, and is sent back.
    void forgetProviderParts();

    void trimHistory();
    /// Replace the payload of the oldest tool results of the history until `total_bytes` (the
    /// size of the history at the call) is within the byte budget. The results of the newest
    /// tool-results message go last, and only its final result is guaranteed to survive: one
    /// step may return several large results at once, so keeping the whole message would leave
    /// the budget broken. Returns the size of the history that is left.
    size_t elideOldestToolResults(size_t total_bytes);
    /// Replace the text and the tool-call arguments of the oldest assistant messages until
    /// `total_bytes` is within the byte budget. What the model wrote is the other half of a turn,
    /// and the per-step caps bound one step and not their sum: a turn of many steps, each with a
    /// statement of its own, is over the budget with every single message within its cap. The
    /// newest step goes last - it is the one the results the model is about to reason over answer.
    /// Returns the size of the history that is left.
    size_t elideOldestAssistantSteps(size_t total_bytes);
    /// Cut the question of the current turn down to the byte budget, keeping its beginning and
    /// its end, with a notice of what was left out between them. This is the last resort: the
    /// question itself is never dropped, so an oversized one (a pasted log) would otherwise break
    /// the budget on its own.
    void truncateCurrentQuestion(size_t total_bytes);
    static ai::JsonValue truncateOversizedToolResult(ai::JsonValue value);
    /// Cut the message of a failed tool call down to `max_tool_result_bytes`, with a notice of what
    /// was left out. A failure can quote what the model sent (the SDK dumps the whole arguments of a
    /// call that does not match the schema of the tool), so it is as unbounded as a result.
    static String truncateOversizedToolError(String message);
    /// Cut the text of one assistant step and the string arguments of its tool calls down to
    /// `max_assistant_step_bytes` each, with a notice of what was left out. `max_bytes` is what
    /// is left of the cap for a text, when the step has several.
    static String truncateOversizedAssistantText(String text, size_t max_bytes = max_assistant_step_bytes);
    static ai::JsonValue truncateOversizedToolCallArguments(ai::JsonValue arguments);
    /// The message that the conversation keeps for a step of the model: its text and its tool
    /// calls, and what only the provider understands of it (`AIAgentStep::provider_turn`).
    [[nodiscard]] ai::Message makeAssistantMessage(const AIAgentStep & step) const;
    ai::ToolResult executeToolCall(const ai::ToolCall & call);
};

}
