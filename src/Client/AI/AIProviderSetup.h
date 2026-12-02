#pragma once

#include <Client/AI/AIConfiguration.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Types.h>

#include <filesystem>
#include <optional>
#include <string_view>

namespace DB
{

class ReadBuffer;
class WriteBuffer;

/// The provider that was set up with `? login`, kept between the sessions of the client in a file
/// of its own: the client does not write to its configuration file. The file has an `ai` section
/// with the settings of the client configuration that select a provider (`provider`, a credential,
/// `base_url`, `model`), and it is used when the client configuration does not select one itself.
class AISavedProvider
{
public:
    /// `ai.xml` in the configuration directory of the client: `~/.config/clickhouse`, unless
    /// `XDG_CONFIG_HOME` says otherwise. Empty when there is no home directory.
    static std::filesystem::path getPath();

    /// The saved provider, if there is one. Throws if the file is there but cannot be used.
    static std::optional<AIConfiguration> load();

    /// Writes the file so that only its owner can read it: it may hold an API key.
    static void save(const AIConfiguration & provider);

    /// Returns whether there was a file to remove.
    static bool remove();
};

/// The interactive setup of an AI provider for the agent of the client: what the client shows
/// instead of a dead end when the agent is asked something and nothing is configured, and what
/// `? login` runs. It looks for what can be used on this machine, offers it together with the
/// ways that need only a key, and uses nothing before the user chooses it.
///
/// What it offers:
/// - The sign-in of Anthropic's `ant` command-line tool, when the tool is installed: an account
///   of the Claude Console, billed as API usage. The client keeps the command that prints a
///   short-lived access token, never a token. If nobody is signed in, it offers to run
///   `ant auth login`.
/// - A local model server, when one answers: Ollama or LM Studio, through the OpenAI-compatible API.
/// - An API key of Anthropic or OpenAI, typed with hidden input.
///
/// It does not take the credentials that other tools keep, such as the subscription sign-in of
/// Claude Code (Anthropic does not permit third-party tools to use it) or of Codex.
class AIProviderSetup
{
public:
    struct Result
    {
        /// Only the settings that select a provider are set.
        AIConfiguration provider;
        /// Whether the user wants the provider kept for the future sessions.
        bool save = false;
    };

    AIProviderSetup(ReadBuffer & in_, WriteBuffer & out_);

    /// Show the choices under `header` and set up the chosen one. Returns nothing if the user
    /// cancels.
    std::optional<Result> run(std::string_view header);

    using ModelList = VectorWithMemoryTracking<String>;

    /// A model server found on this machine.
    struct ModelServer
    {
        String name;
        /// The base URL of its OpenAI-compatible API, such as `http://127.0.0.1:11434/v1`.
        String base_url;
        ModelList models;
    };

    /// The model ids of the answer of `GET /v1/models`, or nothing if the text is not such an
    /// answer. Ids that cannot be shown in a terminal as they are (control characters, an
    /// excessive length) are left out. Exposed for tests.
    static std::optional<ModelList> parseModelList(const String & response);

    /// Where the Ollama server is: the `OLLAMA_HOST` environment variable in the forms Ollama
    /// takes it (`host`, `host:port`, `scheme://host:port`; an unspecified address means this
    /// machine), `127.0.0.1:11434` by default. Exposed for tests.
    static String getOllamaURL(const char * ollama_host);

    /// Quote a string so that `/bin/sh` takes it as one word. Exposed for tests.
    static String quoteForShell(std::string_view text);

private:
    struct Option
    {
        enum class Kind : uint8_t
        {
            AnthropicCLI,
            ModelServer,
            AnthropicKey,
            OpenAIKey,
        };

        Kind kind;
        String label;
        /// For `AnthropicCLI`: the path of the tool.
        String path;
        /// For `ModelServer`.
        ModelServer server;
    };

    [[nodiscard]] VectorWithMemoryTracking<Option> findOptions() const;

    /// Returns nothing if the option was given up (no key was typed, the sign-in was declined);
    /// throws if it does not work.
    std::optional<AIConfiguration> setUp(const Option & option);
    std::optional<AIConfiguration> setUpAnthropicCLI(const String & path);
    std::optional<AIConfiguration> setUpModelServer(const ModelServer & server);
    std::optional<AIConfiguration> setUpAPIKey(const String & provider_name, const String & provider_title);

    bool askToSave(const Option & option);

    /// A line of the input, or nothing if the input has ended.
    std::optional<String> readLine(const String & prompt);

    ReadBuffer & in;
    WriteBuffer & out;
};

}
