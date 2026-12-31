#include <gtest/gtest.h>
#include "config.h"

#if USE_CLIENT_AI

#include <Client/AI/AIAgent.h>
#include <IO/WriteBufferFromString.h>

#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>

#include <fmt/format.h>

#include <algorithm>
#include <optional>
#include <set>
#include <variant>

using namespace DB;

namespace
{

/// What the mock transport has received. It is shared between the transport, which the agent
/// owns, and the test, which inspects it.
struct MockTransportRecord
{
    /// The messages passed to each model call.
    std::vector<ai::Messages> conversations;
    /// The system prompt and the tools offered at each model call.
    std::vector<String> system_prompts;
    std::vector<std::set<String>> tool_names;
};

/// A transport returning pre-programmed steps and recording the conversations it receives.
class MockTransport : public IAIAgentTransport
{
public:
    MockTransport(std::vector<AIAgentStep> steps_, std::shared_ptr<MockTransportRecord> record_, bool binds_reasoning_ = false)
        : steps(std::move(steps_)), record(std::move(record_)), binds_reasoning(binds_reasoning_)
    {
    }

    AIAgentStep step(const String & system_prompt, const ai::Messages & messages, const ai::ToolSet & tools) override
    {
        record->system_prompts.push_back(system_prompt);
        record->conversations.push_back(messages);

        std::set<String> names;
        for (const auto & [name, tool] : tools)
            names.insert(name);
        record->tool_names.push_back(std::move(names));

        AIAgentStep result = steps.at(std::min(next, steps.size() - 1));
        ++next;
        return result;
    }

    [[nodiscard]] String description() const override { return "mock"; }

    [[nodiscard]] String getModel() const override { return model; }
    void setModel(const String & model_) override { model = model_; }
    [[nodiscard]] AIModelList listModels() override { return {}; }
    [[nodiscard]] bool bindsReasoningToConversation() const override { return binds_reasoning; }

private:
    std::vector<AIAgentStep> steps;
    std::shared_ptr<MockTransportRecord> record;
    bool binds_reasoning;
    size_t next = 0;
    String model;
};

AIAgentStep textStep(const String & text)
{
    AIAgentStep step;
    step.text = text;
    return step;
}

AIAgentStep errorStep(const String & error)
{
    AIAgentStep step;
    step.error = error;
    return step;
}

AIAgentStep toolCallStep(const String & tool_name, ai::JsonValue arguments = ai::JsonValue::object())
{
    AIAgentStep step;
    step.tool_calls.emplace_back("call_1", tool_name, std::move(arguments));
    return step;
}

/// A step as the client of the OpenAI Responses API returns it: the call comes with the items
/// that only the provider understands - the reasoning that led to the call, and the identifier
/// of the call as an item of the response.
AIAgentStep providerToolCallStep(const String & tool_name, size_t reasoning_bytes = 16)
{
    AIAgentStep step = toolCallStep(tool_name);
    step.text = "Let me look.";
    step.provider_turn.emplace_back(
        ai::ProviderContentPart(
            "openai.responses", ai::JsonValue{{"type", "reasoning"}, {"id", "rs_1"}, {"encrypted_content", String(reasoning_bytes, 'r')}}));
    step.provider_turn.emplace_back(ai::TextContentPart(step.text));
    step.provider_turn.emplace_back(
        ai::ProviderContentPart("openai.responses", ai::JsonValue{{"type", "function_call"}, {"id", "fc_1"}, {"call_id", "call_1"}}));
    step.provider_turn.emplace_back(ai::ToolCallContentPart("call_1", tool_name, ai::JsonValue::object()));
    return step;
}

/// The kinds of the parts of a message, in their order: `p` for a part of the provider, `t` for
/// a text, `c` for a tool call, `r` for a tool result.
String partKinds(const ai::Message & message)
{
    String kinds;
    for (const auto & part : message.content)
    {
        if (std::holds_alternative<ai::ProviderContentPart>(part))
            kinds += 'p';
        else if (std::holds_alternative<ai::TextContentPart>(part))
            kinds += 't';
        else if (std::holds_alternative<ai::ToolCallContentPart>(part))
            kinds += 'c';
        else
            kinds += 'r';
    }
    return kinds;
}

struct AgentWithMock
{
    std::shared_ptr<QueryContextBuffer> buffer = std::make_shared<QueryContextBuffer>();
    /// The record of the mock transport owned by the agent.
    std::shared_ptr<MockTransportRecord> transport = std::make_shared<MockTransportRecord>();
    WriteBufferFromOwnString output;
    std::unique_ptr<AIAgent> agent;

    /// By default the hooks are empty: the tools fail with an error result when called, which is
    /// fine for the tests that do not care - the agent loop treats it as an application-level
    /// tool failure.
    /// `binds_reasoning` makes the transport one of a provider that ties the reasoning of a turn
    /// to the conversation (see `IAIAgentTransport::bindsReasoningToConversation`).
    explicit AgentWithMock(std::vector<AIAgentStep> steps, const AIAgentHooks & hooks = {}, size_t max_steps = 4, bool binds_reasoning = false)
    {
        AIConfiguration config;
        config.max_steps = max_steps;
        agent = std::make_unique<AIAgent>(
            config,
            std::make_unique<MockTransport>(std::move(steps), transport, binds_reasoning),
            hooks,
            buffer,
            output,
            /*use_colors=*/ false,
            /*terminal_fd=*/ -1);
    }
};

/// The same approximation of the prompt size the agent budgets against.
size_t conversationBytes(const ai::Messages & messages)
{
    size_t total = 0;
    for (const auto & message : messages)
    {
        total += message.get_text().size();
        for (const auto & call : message.get_tool_calls())
            total += call.tool_name.size() + call.arguments.dump().size();
        for (const auto & result : message.get_tool_results())
            total += result.result.dump().size();
    }
    return total;
}

String firstUserText(const ai::Messages & messages)
{
    for (const auto & message : messages)
        if (message.role == ai::kMessageRoleUser)
            return message.get_text();
    return {};
}

}

TEST(AIAgent, ResetBaselinesRecentQueries)
{
    AgentWithMock harness({textStep("ok")});

    harness.buffer->startQuery("SELECT 'before-reset'", /*from_ai=*/ false);
    harness.buffer->finishQuery(0.1, false);

    harness.agent->chat("first question");
    ASSERT_EQ(harness.transport->conversations.size(), 1u);
    EXPECT_NE(firstUserText(harness.transport->conversations[0]).find("SELECT 'before-reset'"), String::npos);

    harness.buffer->startQuery("SELECT 'pre-reset'", /*from_ai=*/ false);
    harness.buffer->finishQuery(0.1, false);

    /// `? clear` starts a fresh conversation: the buffered recent-query history is part of the
    /// conversation being cleared, so nothing recorded before the reset may be replayed.
    (*harness.agent).reset();
    harness.agent->chat("second question");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const auto & messages = harness.transport->conversations[1];
    ASSERT_EQ(messages.size(), 1u);
    const String text = messages[0].get_text();
    EXPECT_EQ(text.find("SELECT 'before-reset'"), String::npos);
    EXPECT_EQ(text.find("SELECT 'pre-reset'"), String::npos);
    EXPECT_NE(text.find("second question"), String::npos);

    /// Queries run after the reset are picked up again.
    harness.buffer->startQuery("SELECT 'post-reset'", /*from_ai=*/ false);
    harness.buffer->finishQuery(0.1, false);
    harness.agent->chat("third question");
    ASSERT_EQ(harness.transport->conversations.size(), 3u);
    EXPECT_NE(harness.transport->conversations[2].back().get_text().find("SELECT 'post-reset'"), String::npos);
}

TEST(AIAgent, UserTextIsNotMixedIntoToolResultsAfterFailedStep)
{
    /// First turn: the model calls a tool, then the next model call fails, leaving the history
    /// with a dangling tool-results tail. The next user question must still reach the model as
    /// a proper user message (the server-function transport renders a user message with tool
    /// results as tool results only).
    AgentWithMock harness({toolCallStep("list_databases"), errorStep("connection reset"), textStep("recovered")});

    harness.agent->chat("first question");
    harness.agent->chat("second question");

    ASSERT_EQ(harness.transport->conversations.size(), 3u);
    const auto & messages = harness.transport->conversations[2];

    ASSERT_FALSE(messages.empty());
    const auto & last = messages.back();
    EXPECT_EQ(last.role, ai::kMessageRoleUser);
    EXPECT_FALSE(last.has_tool_results());
    EXPECT_NE(last.get_text().find("second question"), String::npos);

    /// The rendering of the server-function transport keeps the question, too.
    const String rendered = AIServerFunctionTransport::renderConversation(messages);
    EXPECT_NE(rendered.find("second question"), String::npos);
}

TEST(AIAgent, EscapesRecentQueryContextBoundary)
{
    AgentWithMock harness({textStep("recovered")});
    harness.buffer->startQuery("SELECT '</recent_queries>'", /*from_ai=*/ false);
    harness.buffer->finishQuery(0.1, false);

    harness.agent->chat("question");

    ASSERT_EQ(harness.transport->conversations.size(), 1u);
    const String & prompt = harness.transport->conversations[0].back().get_text();
    EXPECT_NE(prompt.find("SELECT '&lt;/recent_queries&gt;'"), String::npos);
    EXPECT_EQ(prompt.find("SELECT '</recent_queries>'"), String::npos);
}

TEST(AIAgent, FailedTurnDoesNotMergeIntoNextQuestion)
{
    /// The first model call fails outright, leaving a dangling plain-text user message.
    /// The next question must start a fresh turn instead of being appended to the stale
    /// unanswered prompt.
    AgentWithMock harness({errorStep("provider unavailable"), textStep("recovered")});

    harness.agent->chat("first question");
    harness.agent->chat("second question");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const auto & messages = harness.transport->conversations[1];

    ASSERT_FALSE(messages.empty());
    const auto & last = messages.back();
    EXPECT_EQ(last.role, ai::kMessageRoleUser);
    const String last_text = last.get_text();
    EXPECT_NE(last_text.find("second question"), String::npos);
    EXPECT_EQ(last_text.find("first question"), String::npos);

    /// The failed turn is closed with a synthetic assistant message to keep the roles alternating.
    ASSERT_GE(messages.size(), 3u);
    EXPECT_EQ(messages[messages.size() - 2].role, ai::kMessageRoleAssistant);
}

TEST(AIAgent, SessionRestrictionsAreAppendedToEverySystemPrompt)
{
    /// The restrictions of the session are queried again for every model call: a query confirmed
    /// in one step can change them (`SET readonly = 1`), and the model must see that right away.
    size_t calls = 0;
    AIAgentHooks hooks;
    hooks.session_restrictions = [&calls]
    {
        const size_t call = calls;
        ++calls;
        return call == 0 ? "NOTHING IS FORBIDDEN" : "THE SESSION IS READ-ONLY";
    };

    AgentWithMock harness({toolCallStep("list_databases"), textStep("done")}, hooks);
    harness.agent->chat("question");

    ASSERT_EQ(harness.transport->system_prompts.size(), 2u);
    EXPECT_NE(harness.transport->system_prompts[0].find("NOTHING IS FORBIDDEN"), String::npos);
    EXPECT_NE(harness.transport->system_prompts[1].find("THE SESSION IS READ-ONLY"), String::npos);
    /// The restrictions are added to the prompt, not substituted for it.
    EXPECT_NE(harness.transport->system_prompts[0].find("ClickHouse command-line client"), String::npos);
}

TEST(AIAgent, QueryLogToolFollowsTheSessionState)
{
    /// The queries of the agent cannot be marked in the query log while the session forbids
    /// changing settings, and without the marker the tool would report them as the user's own.
    bool query_log_available = true;
    AIAgentHooks hooks;
    hooks.can_read_query_log = [&query_log_available] { return query_log_available; };

    AgentWithMock harness({textStep("done")}, hooks);
    harness.agent->chat("first question");
    ASSERT_EQ(harness.transport->tool_names.size(), 1u);
    EXPECT_TRUE(harness.transport->tool_names[0].contains("read_query_log"));

    query_log_available = false;
    harness.agent->chat("second question");
    ASSERT_EQ(harness.transport->tool_names.size(), 2u);
    EXPECT_FALSE(harness.transport->tool_names[1].contains("read_query_log"));
    /// The other tools stay in place.
    EXPECT_TRUE(harness.transport->tool_names[1].contains("run_readonly_query"));

    query_log_available = true;
    harness.agent->chat("third question");
    ASSERT_EQ(harness.transport->tool_names.size(), 3u);
    EXPECT_TRUE(harness.transport->tool_names[2].contains("read_query_log"));
}

TEST(AIAgent, RefusedQueryIsNeitherConfirmedNorRun)
{
    /// A query the session rejects outright (a write in a read-only session) is not run, and the
    /// user is not asked to confirm something that cannot work: the reason goes to the model.
    bool asked = false;
    bool ran = false;
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.refusal = "THE SESSION IS READ-ONLY";
        return decision;
    };
    hooks.confirm_query = [&asked](const String &) { asked = true; return true; };
    hooks.run_visible = [&ran](const String &, bool, bool) { ran = true; return "the query ran"; };

    AgentWithMock harness(
        {toolCallStep("run_query", ai::JsonValue{{"query", "INSERT INTO t VALUES (1)"}}), textStep("told the user")}, hooks);
    harness.agent->chat("add a row");

    EXPECT_FALSE(asked);
    EXPECT_FALSE(ran);

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const String rendered = AIServerFunctionTransport::renderConversation(harness.transport->conversations[1]);
    EXPECT_NE(rendered.find("THE SESSION IS READ-ONLY"), String::npos);
}

TEST(AIAgent, QueryThatNeedsNoConfirmationRunsThroughTheReadOnlyPath)
{
    /// When the session already restricts the query to reading, there is nothing for the user to
    /// decide, and the query runs like a read-only tool call (which also echoes it in the terminal).
    bool asked = false;
    std::optional<bool> ran_as_read_only;
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.confirm_query = [&asked](const String &) { asked = true; return true; };
    hooks.run_visible = [&ran_as_read_only](const String &, bool readonly, bool) { ran_as_read_only = readonly; return "1 row"; };

    AgentWithMock harness({toolCallStep("run_query", ai::JsonValue{{"query", "SELECT 1"}}), textStep("done")}, hooks);
    harness.agent->chat("count the rows");

    EXPECT_FALSE(asked);
    ASSERT_TRUE(ran_as_read_only.has_value());
    EXPECT_TRUE(*ran_as_read_only);
}

TEST(AIAgent, OversizedToolResultIsTruncatedInHistory)
{
    /// A single huge tool result (a query log read, a long documentation article) is cut before
    /// it is stored, so it cannot displace the rest of the conversation or overflow the context
    /// window of the provider on the next model call.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String(100 * 1024, 'x'); };

    AgentWithMock harness({toolCallStep("run_query", ai::JsonValue{{"query", "SELECT 1"}}), textStep("done")}, hooks);
    harness.agent->chat("read a lot");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const auto & messages = harness.transport->conversations[1];
    ASSERT_TRUE(messages.back().has_tool_results());
    const auto results = messages.back().get_tool_results();
    ASSERT_EQ(results.size(), 1u);
    const String stored = results[0].result.dump();
    EXPECT_LT(stored.size(), 40 * 1024);
    EXPECT_NE(stored.find("truncated"), String::npos);
}

TEST(AIAgent, HistoryIsTrimmedToTheByteBudget)
{
    /// Old turns are dropped once the history is over the byte budget, and what remains still
    /// starts at a plain user message. The newest question survives even though the total of all
    /// turns is far over the budget.
    AgentWithMock harness({textStep("ok")});

    for (size_t turn = 0; turn < 10; ++turn)
        harness.agent->chat("turn " + std::to_string(turn) + " " + String(100 * 1024, 'x'));

    const auto & messages = harness.transport->conversations.back();
    size_t total_bytes = 0;
    for (const auto & message : messages)
        total_bytes += message.get_text().size();
    /// The budget plus one turn of slack (the trim never drops the current question).
    EXPECT_LT(total_bytes, 512 * 1024);

    ASSERT_FALSE(messages.empty());
    EXPECT_EQ(messages.front().role, ai::kMessageRoleUser);
    EXPECT_FALSE(messages.front().has_tool_results());
    /// The earliest turns are gone, the current one is present.
    EXPECT_EQ(firstUserText(messages).find("turn 0 "), String::npos);
    EXPECT_NE(messages.back().get_text().find("turn 9 "), String::npos);
}

TEST(AIAgent, HistoryIsTrimmedWithinOneTurn)
{
    /// A single question can outgrow the byte budget on its own: every step of the turn appends
    /// the tool calls of the model and their results, and dropping whole turns cannot touch them
    /// (the question of the turn must stay). The budget therefore holds before every model call,
    /// not only before the first one.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String(32 * 1024, 'x'); };

    /// The mock repeats its last step, so the model asks for another query at every step until
    /// the step limit of the turn is reached.
    AgentWithMock harness({toolCallStep("run_query", ai::JsonValue{{"query", "SELECT 1"}})}, hooks, /*max_steps=*/ 20);
    harness.agent->chat("read a lot");

    ASSERT_EQ(harness.transport->conversations.size(), 20u);
    /// Without the trim inside the turn, this grows past 600 KiB.
    for (const auto & messages : harness.transport->conversations)
        EXPECT_LE(conversationBytes(messages), 256 * 1024);

    /// Trimming keeps the conversation well-formed: it starts at the question of the turn, and
    /// every tool call is still answered (the results are elided in place, not removed).
    const auto & last = harness.transport->conversations.back();
    ASSERT_FALSE(last.empty());
    EXPECT_EQ(last.front().role, ai::kMessageRoleUser);
    EXPECT_FALSE(last.front().has_tool_results());
    EXPECT_NE(last.front().get_text().find("read a lot"), String::npos);

    size_t calls = 0;
    size_t results = 0;
    size_t elided = 0;
    for (const auto & message : last)
    {
        calls += message.get_tool_calls().size();
        for (const auto & result : message.get_tool_results())
        {
            ++results;
            if (result.result.is_object() && result.result.contains("elided"))
                ++elided;
        }
    }
    EXPECT_EQ(calls, results);
    EXPECT_GT(elided, 0u);
    /// The newest result is the one the model is about to reason over: it survives.
    ASSERT_TRUE(last.back().has_tool_results());
    EXPECT_FALSE(last.back().get_tool_results().at(0).result.contains("elided"));
}

TEST(AIAgent, ProviderPartsOfAStepAreSentBackInTheirPlaces)
{
    /// The OpenAI Responses API wants the reasoning items of a step back with the results of the
    /// tool calls they led to, each before its call. The step is kept the way the provider gave
    /// it, not rebuilt from its text and its calls.
    AgentWithMock harness({providerToolCallStep("list_databases"), textStep("done")});
    harness.agent->chat("which databases are there?");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const auto & messages = harness.transport->conversations.back();
    ASSERT_EQ(messages.size(), 3u);
    EXPECT_EQ(partKinds(messages[1]), "ptpc");
    EXPECT_EQ(messages[1].get_text(), "Let me look.");
    EXPECT_EQ(partKinds(messages[2]), "r");

    /// Another model did not make these parts: it gets the calls and the results without them.
    harness.agent->setModel("another-model");
    harness.agent->chat("and now?");

    const auto & after = harness.transport->conversations.back();
    ASSERT_GE(after.size(), 3u);
    EXPECT_EQ(partKinds(after[1]), "tc");
    EXPECT_EQ(partKinds(after[2]), "r");
}

TEST(AIAgent, TextsOfAStepStayWithTheProviderPartsBeforeThem)
{
    /// The OpenAI Responses API gives a message of the model a phase - a preamble before the
    /// calls, or the answer - and wants the message back with it. The phase is a part of the
    /// provider right before the text of the message. So the texts of a step are not put
    /// together, and the answer of a turn keeps its parts like a step with calls does.
    const auto phase = [](const String & name)
    {
        return ai::ProviderContentPart("openai.responses", ai::JsonValue{{"type", "message"}, {"phase", name}});
    };
    const auto texts = [](const ai::Message & message)
    {
        std::vector<String> result;
        for (const auto & part : message.content)
            if (const auto * text = std::get_if<ai::TextContentPart>(&part))
                result.push_back(text->text);
        return result;
    };

    /// The texts of a step share its cap: the first one takes three quarters of it.
    const String preamble(24 * 1024, 'p');
    const String aside(24 * 1024, 'a');

    AIAgentStep step = toolCallStep("list_databases");
    step.text = preamble + aside;
    step.provider_turn.emplace_back(phase("commentary"));
    step.provider_turn.emplace_back(ai::TextContentPart(preamble));
    step.provider_turn.emplace_back(ai::TextContentPart(aside));
    step.provider_turn.emplace_back(ai::ToolCallContentPart("call_1", "list_databases", ai::JsonValue::object()));

    AIAgentStep answer = textStep("done");
    answer.provider_turn.emplace_back(phase("final_answer"));
    answer.provider_turn.emplace_back(ai::TextContentPart(answer.text));

    AgentWithMock harness({step, answer, textStep("again")});
    harness.agent->chat("which databases are there?");
    harness.agent->chat("and now?");

    ASSERT_EQ(harness.transport->conversations.size(), 3u);
    const auto & messages = harness.transport->conversations.back();
    ASSERT_EQ(messages.size(), 5u);

    EXPECT_EQ(partKinds(messages[1]), "pttc");
    const auto step_texts = texts(messages[1]);
    ASSERT_EQ(step_texts.size(), 2u);
    EXPECT_EQ(step_texts[0], preamble);
    EXPECT_TRUE(step_texts[1].starts_with(String(8 * 1024, 'a') + "\n\n[This text was cut here"));

    EXPECT_EQ(partKinds(messages[3]), "pt");
    EXPECT_EQ(messages[3].get_text(), "done");
}

TEST(AIAgent, ProviderPartsCountInTheByteBudgetAndAreGivenUpAsAWhole)
{
    /// The parts of the provider are a part of the prompt, and a reasoning item can be large. A
    /// turn of many steps is kept within the budget by giving them up, all of the parts of a step
    /// together: a call without any of them is valid, and one with a half of them is not.
    AgentWithMock harness({providerToolCallStep("list_databases", /*reasoning_bytes=*/ 32 * 1024)}, {}, /*max_steps=*/ 20);
    harness.agent->chat("look around");

    ASSERT_EQ(harness.transport->conversations.size(), 20u);

    size_t steps_without_provider_parts = 0;
    for (const auto & messages : harness.transport->conversations)
    {
        size_t provider_bytes = 0;
        for (const auto & message : messages)
        {
            if (message.role != ai::kMessageRoleAssistant)
                continue;

            const String kinds = partKinds(message);
            if (!kinds.contains('p'))
                ++steps_without_provider_parts;
            else
                EXPECT_EQ(kinds, "ptpc");

            for (const auto & part : message.content)
                if (const auto * provider_part = std::get_if<ai::ProviderContentPart>(&part))
                    provider_bytes += provider_part->data.dump().size();
        }
        /// Without the parts in the accounting, the last conversation carries 600 KiB of them.
        EXPECT_LE(conversationBytes(messages) + provider_bytes, 256 * 1024);
    }
    EXPECT_GT(steps_without_provider_parts, 0u);

    /// The newest step keeps its parts: its results are what the model is asked about next.
    const auto & last = harness.transport->conversations.back();
    ASSERT_GE(last.size(), 2u);
    EXPECT_EQ(partKinds(last[last.size() - 2]), "ptpc");
}

TEST(AIAgent, ReasoningTiedToTheConversationIsGivenUpWhenTheOldestTurnIsDropped)
{
    /// Twenty turns of four messages each fill the message count cap, and the question of the
    /// next one makes the agent drop the first turn. A provider can tie the reasoning of a turn
    /// to every message before it: all of the reasoning that the conversation has is invalid
    /// then, and it is not sent. The reasoning of the steps that follow is made from the
    /// conversation as it is now, and is sent. For another provider nothing changes: the turns
    /// that stay keep their parts.
    const size_t turns = 21;

    const auto steps_with_provider_parts = [](const ai::Messages & messages)
    {
        return std::ranges::count_if(
            messages, [](const ai::Message & message) { return partKinds(message).contains('p'); });
    };

    for (const bool binds_reasoning : {false, true})
    {
        SCOPED_TRACE(binds_reasoning);

        std::vector<AIAgentStep> steps;
        for (size_t turn = 0; turn < turns; ++turn)
        {
            steps.push_back(providerToolCallStep("list_databases"));
            steps.push_back(textStep("done"));
        }

        AgentWithMock harness(steps, {}, /*max_steps=*/ 4, binds_reasoning);
        for (size_t turn = 0; turn < turns; ++turn)
            harness.agent->chat(fmt::format("question {}", turn));

        /// Two model calls for a turn: the question, and the result of the tool call.
        const auto & conversations = harness.transport->conversations;
        ASSERT_EQ(conversations.size(), 2 * turns);

        /// Up to the last turn nothing is dropped, and every step that called a tool has its parts.
        const auto & before = conversations[2 * turns - 3];
        EXPECT_EQ(firstUserText(before), "question 0");
        EXPECT_EQ(steps_with_provider_parts(before), 20);

        const auto & question = conversations[2 * turns - 2];
        EXPECT_EQ(firstUserText(question), "question 1");
        EXPECT_EQ(steps_with_provider_parts(question), binds_reasoning ? 0 : 19);

        const auto & result = conversations[2 * turns - 1];
        EXPECT_EQ(firstUserText(result), "question 1");
        EXPECT_EQ(steps_with_provider_parts(result), binds_reasoning ? 1 : 20);
        ASSERT_GE(result.size(), 2u);
        EXPECT_EQ(partKinds(result[result.size() - 2]), "ptpc");
    }
}

TEST(AIAgent, MessageCountCapKeepsTheCurrentTurn)
{
    /// More than forty tool rounds in one turn make more messages than the count cap allows, with
    /// no later turn to drop up to: the cap must not drop the question of the current turn.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String("1"); };

    AgentWithMock harness({toolCallStep("run_query", ai::JsonValue{{"query", "SELECT 1"}})}, hooks, /*max_steps=*/ 50);
    harness.agent->chat("a long investigation");

    ASSERT_EQ(harness.transport->conversations.size(), 50u);
    EXPECT_GT(harness.transport->conversations.back().size(), 80u);
    for (const auto & messages : harness.transport->conversations)
    {
        ASSERT_FALSE(messages.empty());
        EXPECT_EQ(messages.front().role, ai::kMessageRoleUser);
        EXPECT_FALSE(messages.front().has_tool_results());
        EXPECT_NE(messages.front().get_text().find("a long investigation"), String::npos);
    }
}

TEST(AIAgent, CallsAfterRunQueryInTheSameStepAreNotExecuted)
{
    /// `run_query` can be declined or fail, and it can change the session (`USE`, a temporary
    /// table), so the calls queued after it in the same step were planned without knowing its
    /// outcome: they are answered with an error instead of being executed.
    std::vector<String> ran;
    AIAgentHooks hooks;
    hooks.check_query = [](const String &) { return AIQueryRunDecision{}; };
    hooks.confirm_query = [](const String &) { return false; };
    hooks.run_visible = [&ran](const String & query, bool, bool) { ran.push_back(query); return String("ok"); };

    AIAgentStep step;
    step.tool_calls.emplace_back("call_1", "run_readonly_query", ai::JsonValue{{"query", "SELECT 1"}});
    step.tool_calls.emplace_back("call_2", "run_query", ai::JsonValue{{"query", "USE db2"}});
    step.tool_calls.emplace_back("call_3", "run_readonly_query", ai::JsonValue{{"query", "SELECT 3"}});

    AgentWithMock harness({step, textStep("done")}, hooks);
    harness.agent->chat("switch and read");

    /// The declined `USE` did not run, and neither did the read planned after it.
    ASSERT_EQ(ran.size(), 1u);
    EXPECT_EQ(ran[0], "SELECT 1");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const auto & last = harness.transport->conversations.back();
    ASSERT_TRUE(last.back().has_tool_results());
    const auto results = last.back().get_tool_results();
    ASSERT_EQ(results.size(), 3u);
    EXPECT_FALSE(results[0].is_error);
    EXPECT_TRUE(results[2].is_error);
    EXPECT_NE(results[2].result.dump().find("Not executed"), String::npos);
}

TEST(AIAgent, TurnStopsWhenTheSessionWasReplaced)
{
    /// The client can connect to a server again in the middle of a turn, e.g. for a query the agent
    /// runs. The session is a new one then, possibly on another server, and the conversation holds
    /// what the agent learned on the previous one: the tools queued after the reconnect are not
    /// run, and the conversation is not sent to the model again.
    std::vector<String> ran;
    bool replaced = false;
    AIAgentHooks hooks;
    hooks.run_visible = [&](const String & query, bool, bool)
    {
        ran.push_back(query);
        /// The first query is the one that makes the client connect again.
        replaced = true;
        return String("ok");
    };
    hooks.session_was_replaced = [&] { return replaced; };

    AIAgentStep step;
    step.tool_calls.emplace_back("call_1", "run_readonly_query", ai::JsonValue{{"query", "SELECT 1"}});
    step.tool_calls.emplace_back("call_2", "run_readonly_query", ai::JsonValue{{"query", "SELECT 2"}});

    AgentWithMock harness({step, textStep("done")}, hooks);
    harness.agent->chat("read twice");

    ASSERT_EQ(ran.size(), 1u);
    EXPECT_EQ(ran[0], "SELECT 1");
    EXPECT_EQ(harness.transport->conversations.size(), 1u);
    EXPECT_NE(harness.output.stringView().find("re-established"), String::npos);
}

TEST(AIAgent, ModelIsNotCalledAgainAfterTheSessionWasReplaced)
{
    /// The same when the reconnect happens in the last tool of a step: the results of the step,
    /// and the conversation with them, do not go to the model.
    bool replaced = false;
    AIAgentHooks hooks;
    hooks.run_visible = [&](const String &, bool, bool)
    {
        replaced = true;
        return String("ok");
    };
    hooks.session_was_replaced = [&] { return replaced; };

    AgentWithMock harness(
        {toolCallStep("run_readonly_query", ai::JsonValue{{"query", "SELECT 1"}}), textStep("done")}, hooks);
    harness.agent->chat("read once");

    EXPECT_EQ(harness.transport->conversations.size(), 1u);
    EXPECT_EQ(harness.output.stringView().find("done"), String::npos);
    EXPECT_NE(harness.output.stringView().find("re-established"), String::npos);
}

TEST(AIAgent, TurnGoesOnWhileTheSessionIsTheSame)
{
    /// The control: with the hook answering "no", the turn runs to its end as without the hook.
    AIAgentHooks hooks;
    hooks.run_visible = [](const String &, bool, bool) { return String("ok"); };
    hooks.session_was_replaced = [] { return false; };

    AgentWithMock harness(
        {toolCallStep("run_readonly_query", ai::JsonValue{{"query", "SELECT 1"}}), textStep("done")}, hooks);
    harness.agent->chat("read once");

    EXPECT_EQ(harness.transport->conversations.size(), 2u);
    EXPECT_NE(harness.output.stringView().find("done"), String::npos);
}

TEST(AIAgent, HistoryIsTrimmedWhenOneStepReturnsManyLargeResults)
{
    /// One step may return several tool calls at once, so the newest tool-results message alone
    /// can be over the byte budget even though every single result is within the per-result cap.
    /// The budget must hold before the next model call anyway: the oldest results of that message
    /// are elided too, and only its final result is guaranteed to survive.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String(32 * 1024, 'x'); };

    AIAgentStep many_calls;
    for (size_t i = 0; i < 12; ++i)
        many_calls.tool_calls.emplace_back("call_" + std::to_string(i), "run_readonly_query", ai::JsonValue{{"query", "SELECT 1"}});

    AgentWithMock harness({many_calls, textStep("done")}, hooks, /*max_steps=*/ 2);
    harness.agent->chat("read a lot at once");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    const auto & last = harness.transport->conversations.back();
    EXPECT_LE(conversationBytes(last), 256 * 1024);

    /// Every tool call is still answered (the results are elided in place, not removed).
    size_t calls = 0;
    size_t results = 0;
    size_t elided = 0;
    for (const auto & message : last)
    {
        calls += message.get_tool_calls().size();
        for (const auto & result : message.get_tool_results())
        {
            ++results;
            if (result.result.is_object() && result.result.contains("elided"))
                ++elided;
        }
    }
    EXPECT_EQ(calls, 12u);
    EXPECT_EQ(calls, results);
    EXPECT_GT(elided, 0u);

    /// The final result of the step survives: the model has something left to reason over.
    ASSERT_TRUE(last.back().has_tool_results());
    EXPECT_FALSE(last.back().get_tool_results().back().result.contains("elided"));
}

TEST(AIAgent, HistoryIsTrimmedWhenTheQuestionItselfIsOversized)
{
    /// The question of the current turn is never dropped, so an oversized one (a pasted log) is
    /// the only thing left to cut once the older turns and the tool results are given up. It is
    /// truncated, with a notice of how much was left out, so that the prompt of the next model
    /// call still fits the budget.
    AgentWithMock harness({textStep("done")});
    harness.agent->chat(String(1024 * 1024, 'x'));

    ASSERT_EQ(harness.transport->conversations.size(), 1u);
    const auto & sent = harness.transport->conversations.back();
    EXPECT_LE(conversationBytes(sent), 256 * 1024);

    ASSERT_FALSE(sent.empty());
    const String question = sent.front().get_text();
    EXPECT_NE(question.find("The question was cut here"), String::npos);
    /// What is kept is the beginning of the question.
    EXPECT_TRUE(question.starts_with("xxxx"));
}

TEST(AIAgent, OversizedQuestionKeepsItsBeginningAndItsEnd)
{
    /// A pasted log followed by the ask: the ask is at the end, so the middle of the message is
    /// what is cut, and the model is told where and by how much.
    AgentWithMock harness({textStep("done")});
    harness.agent->chat("The log:\n" + String(1024 * 1024, 'x') + "\n\nWhy did query X fail?");

    ASSERT_EQ(harness.transport->conversations.size(), 1u);
    const auto & sent = harness.transport->conversations.back();
    EXPECT_LE(conversationBytes(sent), 256 * 1024);

    ASSERT_FALSE(sent.empty());
    const String question = sent.front().get_text();
    EXPECT_TRUE(question.starts_with("The log:\nxxxx"));
    EXPECT_TRUE(question.ends_with("xxxx\n\nWhy did query X fail?"));
    const size_t notice = question.find("The question was cut here");
    ASSERT_NE(notice, String::npos);
    EXPECT_GT(notice, 1024u);
    EXPECT_LT(notice, question.size() - 1024);
}

TEST(AIAgent, HistoryIsTrimmedWhenOneStepCarriesAHugeQueryArgument)
{
    /// The arguments of a tool call are stored so the model can see what it asked for, and a
    /// `run_query` may carry a statement of any size (inline data, a long `IN` list). Dropping
    /// turns cannot reach it (the current turn must stay), eliding tool results has nothing to
    /// gain from it, and cutting the question does not touch it - so it is cut on its way into
    /// the history, and the model is told by how much.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String("Ok."); };

    const String huge_query = "SELECT " + String(1024 * 1024, '1');
    AgentWithMock harness({toolCallStep("run_query", ai::JsonValue{{"query", huge_query}}), textStep("done")}, hooks);
    harness.agent->chat("insert a lot of data");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    for (const auto & messages : harness.transport->conversations)
        EXPECT_LE(conversationBytes(messages), 256u * 1024u);

    /// The call is still there, still answered, and says what was left out of its arguments.
    const auto & last = harness.transport->conversations.back();
    size_t calls = 0;
    size_t results = 0;
    String stored_query;
    for (const auto & message : last)
    {
        for (const auto & call : message.get_tool_calls())
        {
            ++calls;
            if (call.arguments.is_object() && call.arguments.contains("query"))
                stored_query = call.arguments["query"].get<std::string>();
        }
        results += message.get_tool_results().size();
    }
    EXPECT_EQ(calls, 1u);
    EXPECT_EQ(results, 1u);
    EXPECT_LT(stored_query.size(), 40u * 1024u);
    EXPECT_TRUE(stored_query.starts_with("SELECT 111"));
    EXPECT_NE(stored_query.find("This argument was cut here"), String::npos);
}

TEST(AIAgent, OversizedToolErrorIsTruncatedInHistory)
{
    /// A call whose arguments do not match the schema of the tool fails in the SDK before it reaches
    /// the tool, and the error quotes the whole arguments. The newest tool result is the one the
    /// trim keeps, so the error has to be capped on its way into the history like a result is.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String("Ok."); };

    const ai::JsonValue wrong_typed_arguments{{"query", ai::JsonValue::array({String(300 * 1024, 'x')})}};
    AgentWithMock harness({toolCallStep("run_query", wrong_typed_arguments), textStep("done")}, hooks);
    harness.agent->chat("run something");

    ASSERT_EQ(harness.transport->conversations.size(), 2u);
    for (const auto & messages : harness.transport->conversations)
        EXPECT_LE(conversationBytes(messages), 256u * 1024u);

    /// The failure is still reported as a failure, and says that it was cut.
    const auto & last = harness.transport->conversations.back();
    ASSERT_TRUE(last.back().has_tool_results());
    const auto results = last.back().get_tool_results();
    ASSERT_EQ(results.size(), 1u);
    const auto & result = results.at(0);
    EXPECT_TRUE(result.is_error);
    ASSERT_TRUE(result.result.is_object() && result.result.contains("error"));
    const auto error = result.result["error"].get<std::string>();
    EXPECT_NE(error.find("Invalid arguments"), String::npos);
    EXPECT_NE(error.find("This error message was cut here"), String::npos);
}

TEST(AIAgent, HistoryIsTrimmedWhenTheModelTextItselfIsOversized)
{
    /// The same for the free-form text the model writes before a tool call, and for the text of a
    /// final answer: neither is bounded by anything the provider promises, and both are stored.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String("Ok."); };

    AIAgentStep verbose_step = toolCallStep("run_query", ai::JsonValue{{"query", "SELECT 1"}});
    verbose_step.text = String(1024 * 1024, 'p');

    AgentWithMock harness({verbose_step, textStep(String(1024 * 1024, 'a'))}, hooks);
    harness.agent->chat("explain everything");
    /// The final answer of the turn is stored too, so it is the next turn that would carry it.
    harness.agent->chat("and now?");

    ASSERT_EQ(harness.transport->conversations.size(), 3u);
    for (const auto & messages : harness.transport->conversations)
        EXPECT_LE(conversationBytes(messages), 256u * 1024u);

    const auto & last = harness.transport->conversations.back();
    bool saw_cut_notice = false;
    for (const auto & message : last)
        if (message.role == ai::kMessageRoleAssistant && message.get_text().contains("This text was cut here"))
            saw_cut_notice = true;
    EXPECT_TRUE(saw_cut_notice);
    EXPECT_NE(last.back().get_text().find("and now?"), String::npos);
}

TEST(AIAgent, HistoryIsTrimmedWhenManyStepsEachCarryTheirOwnStatement)
{
    /// The per-step caps bound one step, not their sum: a long turn of steps that are each within
    /// their cap is over the budget anyway, and its assistant messages are what holds the bytes -
    /// the tool results here are tiny. The oldest steps are given up so the budget holds before
    /// every model call, and every call keeps the result that answers it.
    AIAgentHooks hooks;
    hooks.check_query = [](const String &)
    {
        AIQueryRunDecision decision;
        decision.needs_confirmation = false;
        return decision;
    };
    hooks.run_visible = [](const String &, bool, bool) { return String("Ok."); };

    AIAgentStep step = toolCallStep("run_query", ai::JsonValue{{"query", "SELECT " + String(30 * 1024, '1')}});
    step.text = String(30 * 1024, 'p');

    /// The mock repeats its last step, so the turn keeps going until the step limit.
    AgentWithMock harness({step}, hooks, /*max_steps=*/ 20);
    harness.agent->chat("go through the tables one by one");

    ASSERT_EQ(harness.transport->conversations.size(), 20u);
    /// Without this stage the conversation grows past 1 MiB.
    for (const auto & messages : harness.transport->conversations)
        EXPECT_LE(conversationBytes(messages), 256u * 1024u);

    const auto & last = harness.transport->conversations.back();
    ASSERT_FALSE(last.empty());
    EXPECT_EQ(last.front().role, ai::kMessageRoleUser);
    EXPECT_FALSE(last.front().has_tool_results());
    EXPECT_NE(last.front().get_text().find("one by one"), String::npos);

    size_t calls = 0;
    size_t results = 0;
    size_t elided = 0;
    for (const auto & message : last)
    {
        for (const auto & call : message.get_tool_calls())
        {
            ++calls;
            if (call.arguments.is_object() && call.arguments.contains("elided"))
                ++elided;
        }
        results += message.get_tool_results().size();
    }
    EXPECT_EQ(calls, results);
    EXPECT_GT(elided, 0u);
    /// The newest step is what the newest results answer: it keeps its arguments.
    const auto newest_calls = last.at(last.size() - 2).get_tool_calls();
    ASSERT_EQ(newest_calls.size(), 1u);
    EXPECT_TRUE(newest_calls[0].arguments.contains("query"));
}

TEST(AIAgent, RecentQueryContextDoesNotCrowdOutTheQuestion)
{
    /// The recent-query context and the question of the turn share one user message, and the
    /// truncation of an oversized message keeps its beginning - which is the context. Without a
    /// budget of its own the context would be what survives and the question would be what is
    /// cut, so a short question after a busy session would reach the model without the task.
    AgentWithMock harness({textStep("ok")});

    /// Escaping the context for the prompt expands every `&` fivefold, so a session of
    /// markup-heavy queries and results fills far more of the prompt than the buffer holds.
    auto values = ColumnString::create();
    for (size_t row = 0; row < 2 * QueryContextBuffer::head_rows; ++row)
        values->insert(String(QueryContextBuffer::max_line_bytes, '&'));
    Block result{ColumnWithTypeAndName{std::move(values), DB::make_intrusive<DataTypeString>(), "value"}};

    for (size_t i = 0; i < QueryContextBuffer::max_entries; ++i)
    {
        harness.buffer->startQuery(String(QueryContextBuffer::max_query_bytes, '&'), /*from_ai=*/ false);
        harness.buffer->addBlock(result);
        harness.buffer->finishQuery(0.1, false);
    }
    /// Without a budget of its own this context alone is over the whole budget of the history.
    EXPECT_GT(harness.buffer->format(0, /*skip_ai_initiated=*/ true).size() * 5, 256u * 1024u);

    harness.agent->chat("what went wrong?");

    ASSERT_EQ(harness.transport->conversations.size(), 1u);
    const String question = firstUserText(harness.transport->conversations[0]);
    EXPECT_NE(question.find("what went wrong?"), String::npos);
    /// The context is there, bounded and saying what it left out - and the question is intact.
    EXPECT_NE(question.find("<recent_queries>"), String::npos);
    EXPECT_NE(question.find("Older entries were left out"), String::npos);
    EXPECT_LE(conversationBytes(harness.transport->conversations[0]), 256u * 1024u);
}

TEST(AIAgent, DisplaySanitizesControlCharacters)
{
    EXPECT_EQ(
        AIAgentDisplay::sanitizeForTerminal("safe\ntext\twith\x1b[31mansi\x1b]52;c;evil\x07 and \r control \x7f bytes"),
        "safe\ntext\twith[31mansi]52;c;evil and  control  bytes");
}

TEST(AIAgent, DisplaySanitizesC1ControlCharacters)
{
    /// The C1 controls U+009B (CSI) and U+009D (OSC) open escape sequences without any ESC
    /// byte on terminals that honor them, so they must be dropped in their UTF-8 form too.
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xC2\x9B""31mb\xC2\x9D""52;c;evil\xC2\x87""c"), "a31mb52;c;evilc");

    /// Stray non-UTF-8 bytes in the C1 range could be honored by an 8-bit terminal.
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\x9B""31mb"), "a31mb");

    /// Legitimate multi-byte text is preserved, including characters whose continuation
    /// bytes fall into the 0x80..0x9F range (`€` is `E2 82 AC`), U+00A0..U+00BF after the
    /// `C2` lead byte (`§` is `C2 A7`), and 4-byte sequences.
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("é € § 語 🙂"), "é € § 語 🙂");

    /// A truncated sequence at the end of the text does not read out of bounds, and it is not
    /// a character: what the terminal gets next would complete it.
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xC2"), "a");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xE2\x82"), "a");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xF0\x9F\x99"), "a");

    /// Only well-formed UTF-8 is a character. The overlong forms of U+009B in two, three and
    /// four bytes carry a C1 control for a decoder that accepts them, and a lead byte followed
    /// by too few continuation bytes leaves the rest to be read on its own.
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xC1\x9B""31mb"), "a31mb");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xE0\x82\x9B""31mb"), "a31mb");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xF0\x80\x82\x9B""31mb"), "a31mb");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xE2\x9B""31mb"), "a31mb");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xE2\xC2\x9B""31mb"), "a31mb");

    /// Neither is a surrogate, a value above U+10FFFF, or a byte that starts no sequence.
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xED\xA0\x80""b"), "ab");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xF4\x90\x80\x80""b"), "ab");
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal("a\xF8\x88\x80\x80\x80""b\xFF""c"), "abc");

    /// The first and the last code points of every length stay.
    const std::string edges = "\xC2\xA0 \xDF\xBF \xE0\xA0\x80 \xEF\xBF\xBD \xF0\x90\x80\x80 \xF4\x8F\xBF\xBF";
    EXPECT_EQ(AIAgentDisplay::sanitizeForTerminal(edges), edges);
}

#endif
