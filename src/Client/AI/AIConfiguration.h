#pragma once

#include <optional>
#include <string>

namespace DB
{

/// Configuration for AI-based SQL generation
struct AIConfiguration
{
    /// Provider type: "openai", "anthropic", "google" (the Gemini API) or "bedrock" (Amazon Bedrock)
    std::string provider;

    /// API key for the provider
    std::string api_key;

    /// A bearer token for the `anthropic` provider, used instead of an API key and sent as
    /// `Authorization: Bearer`: an OAuth access token of the Anthropic API (what the
    /// `ANTHROPIC_AUTH_TOKEN` environment variable holds) or the token of an LLM gateway.
    /// The `openai` provider has no such setting: its API key is sent as a bearer token already.
    std::string auth_token;

    /// Shell commands that print the API key or the bearer token, for a credential that is kept
    /// in a password manager or is short-lived (`ant auth print-credentials --access-token`).
    /// The command is run when the agent first needs the credential, and again when the provider
    /// rejects it. At most one of the four credential settings is set.
    std::string api_key_command;
    std::string auth_token_command;

    /// Custom API base URL (optional): an OpenAI-compatible service, or a gateway in front of
    /// the Anthropic API or of the Gemini API. For the `bedrock` provider, the endpoint of the
    /// Bedrock runtime (a VPC endpoint), instead of the one of the Region.
    std::string base_url;

    /// The AWS Region of the `bedrock` provider, such as `us-east-1`. When it is not set, it is
    /// the one of the `AWS_REGION` or `AWS_DEFAULT_REGION` environment variable, or else of the
    /// profile of the shared configuration file of AWS. The provider has no credential setting:
    /// the AWS SDK signs the requests with the credentials it finds (the environment, the shared
    /// configuration files of AWS, the role of the machine), or sends the API key of Bedrock from
    /// the `AWS_BEARER_TOKEN_BEDROCK` environment variable.
    std::string aws_region;

    /// Which API of the `openai` provider is spoken: `responses` (the Responses API,
    /// `/v1/responses`) or `chat_completions` (`/v1/chat/completions`). When it is not set, it is
    /// the Responses API for OpenAI itself, where the current models of OpenAI call tools, and
    /// Chat Completions for a custom `base_url`: that is what the OpenAI-compatible services and
    /// the local model servers implement.
    std::string api;

    /// The model to use. When it is not set, it is the default model of the provider's client in
    /// the SDK. The models a credential can use are listed by the provider (see `? model`).
    std::string model;

    /// Temperature for generation (0.0 = deterministic, higher = more creative).
    /// Left unset by default: some models (e.g. reasoning models served behind
    /// OpenAI-compatible gateways) reject the `temperature` parameter, so it is
    /// only sent when explicitly configured via `ai.temperature`.
    std::optional<double> temperature;

    /// Maximum tokens to generate per model call: the text and the tool calls of one step of the
    /// agent together. A statement that the agent writes - a table, a query with a long list, the
    /// page of an application (see `AISkills`) - is the argument of a tool call, so it has to fit.
    /// The limit is not higher, because a call does not stream: the answer has to be complete
    /// within the read timeout of the HTTP client of the SDK, which is two minutes.
    size_t max_tokens = 8192;

    /// Custom system prompt (optional)
    std::string system_prompt;

    /// Maximum steps (model calls) of one agent turn
    size_t max_steps = 24;

    /// Enable schema access - allows AI to query database/table information
    bool enable_schema_access = true;

    /// The directory with the skills of the user: `<skills_path>/<name>/SKILL.md` (see `AISkills`).
    /// When it is not set, it is `skills` in the configuration directory of the client.
    std::string skills_path;

    /// Whether the credential is printed by a command, so it can be asked for again.
    [[nodiscard]] bool hasCredentialCommand() const { return !api_key_command.empty() || !auth_token_command.empty(); }
};

}
