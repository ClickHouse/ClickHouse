#pragma once

#include <ai/ai.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <Client/AI/AIConfiguration.h>
#include <Common/VectorWithMemoryTracking.h>

#include <string_view>

namespace DB
{

/// Result of AI client creation with metadata
struct AIClientResult
{
    std::optional<ai::Client> client;
    bool inferred_from_env = false;
    std::string provider;
    bool no_configuration_found = false;
    /// When the provider was inferred from the environment and the credentials of other
    /// providers are also set, the names of those other environment variables: for each of
    /// the other providers, the one that would be used. Used to tell the user how to switch
    /// when the automatic choice is not the one they meant.
    VectorWithMemoryTracking<std::string> unused_environment_keys;
    /// The environment variable the credential is taken from, when `inferred_from_env`.
    std::string environment_variable;
    /// Where the requests go, when it is not the default endpoint of the provider.
    std::string base_url;
    /// The AWS Region of the `bedrock` provider.
    std::string aws_region;
};

/// Factory for creating AI provider clients
class AIClientFactory
{
public:
    /// Create an AI client based on configuration
    static AIClientResult createClient(const AIConfiguration & config);

    /// Whether the environment has a credential that `createClient` uses when no provider is
    /// configured. Nothing is created and nothing is contacted.
    static bool hasCredentialInEnvironment();

    /// Load AI configuration from Poco configuration
    static AIConfiguration loadConfiguration(const Poco::Util::AbstractConfiguration & config);

    /// Take what selects a provider - its name, its credential, its base URL, its AWS Region, its
    /// API and its model - from `provider`, and keep the rest of `config`. Used for a provider
    /// that was not set in the client configuration but chosen interactively (see
    /// `AIProviderSetup`).
    static void applyProvider(AIConfiguration & config, const AIConfiguration & provider);

    /// Whether the client is built with the `bedrock` provider: it needs what ClickHouse has for the
    /// services of AWS (`USE_AWS_S3`): the signature of the requests and the sources of the credentials.
    static bool hasBedrock();

    /// The AWS Region of the `AWS_REGION` or of the `AWS_DEFAULT_REGION` environment variable.
    /// Empty if there is none.
    static std::string getAWSRegionFromEnvironment();

    /// The AWS Region that the `bedrock` provider uses when `ai.aws_region` does not name one:
    /// of the environment, or else of the profile of the shared configuration file of AWS,
    /// where `aws configure` writes it. Empty if there is none.
    static std::string getDefaultAWSRegion();

    /// Whether `region` can be the name of an AWS Region: lowercase letters, digits and hyphens
    /// (`us-east-1`, `us-gov-west-1`). The name becomes a part of the host name of the endpoint.
    static bool isValidAWSRegion(std::string_view region);

    /// The base URL in the form the SDK takes it. The SDK appends the path of the API with its
    /// version (`/v1/chat/completions`, `/v1/messages`) to the base URL, while a base URL is
    /// commonly written with the version (the API of OpenRouter is documented as `.../api/v1`, and
    /// the `OPENAI_BASE_URL` environment variable holds it this way). So a trailing `/v1` is
    /// removed, instead of sending the requests to `/v1/v1/...`. `version` is that part of the
    /// path for the provider: the Gemini API of the `google` provider is under `/v1beta`.
    static std::string normalizeBaseURL(std::string base_url, std::string_view version = "/v1");

    /// The base URL that the official SDK of the provider would take from the environment: of
    /// the `name` variable (`OPENAI_BASE_URL`, `ANTHROPIC_BASE_URL`), normalized. Empty if there
    /// is none. It is used together with a credential from the environment, and for a key that
    /// is typed in `? login`, which says where the key goes and keeps the address with the key
    /// (see `AIProviderSetup`). A key that is written in the configuration is sent where the
    /// configuration says.
    static std::string getBaseURLFromEnvironment(const char * name);

    /// Whether the base URL of the `openai` provider (normalized; empty by default) is the API of
    /// OpenAI itself, and not of a compatible service, a model server or a gateway.
    static bool isOpenAIItself(const std::string & base_url);

    /// Whether the `openai` provider speaks the Responses API rather than Chat Completions, for
    /// the requests that go to `base_url` (normalized; empty for OpenAI itself). See
    /// `AIConfiguration::api`.
    static bool usesResponsesAPI(const AIConfiguration & config, const std::string & base_url);

    /// Whether the requests of the client of `provider` (the name the SDK gives it) to `base_url`
    /// (normalized; empty by default) are made to say that the provider is not to store them
    /// (`store: false` of OpenAI). The agent sends the whole conversation with every request, so
    /// it needs nothing kept. A request of the Responses API says so on its own, wherever it
    /// goes. A request of Chat Completions says it only when made to, and it is made to for
    /// OpenAI itself only: a compatible service at another address may refuse a parameter that it
    /// does not know.
    static bool asksNotToStore(const std::string & provider, const std::string & base_url);

    /// Whether the models of `provider` (the name the SDK gives its client) tie the reasoning of
    /// a turn to the conversation that it was made in. The current Claude models do: the signature
    /// of a block of reasoning records the system prompt, the tools and every message before the
    /// block, and a request that sends the block back after any of them has changed can be
    /// refused: it is, by default, for the newest models and for the accounts that are new.
    /// Amazon Bedrock serves these models, and says the same of its own API: the signature is "a
    /// hash of all the messages in the conversation". The API of Anthropic is named here as well,
    /// though the SDK does not return the reasoning of its turns yet: it is the same models.
    static bool bindsReasoningToConversation(const std::string & provider);

    struct CommandResult
    {
        int exit_code = 0;
        std::string output;
        std::string errors;
        /// The command wrote more to stdout than what is kept of a stream (64 KiB).
        bool truncated = false;
    };

    /// Run `command` with `/bin/sh`, with nothing on its stdin, and collect what it writes to
    /// stdout and stderr. Throws if the command cannot be run.
    static CommandResult runCommand(const std::string & command);

    /// Run the command of `ai.api_key_command` or `ai.auth_token_command` and return the
    /// credential it prints. Throws if the command fails or prints something that is not a
    /// credential. What the command printed to stdout is never put into a message.
    static std::string runCredentialCommand(const std::string & command);
};

}
