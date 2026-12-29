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
/// `base_url`, `aws_region`, `model`), and it is used when the client configuration does not select
/// one itself.
///
/// The sessions of the client share the file. What changes it - `save`, `saveModel`, `remove` -
/// holds the lock of `ai.xml.lock` beside it meanwhile, a file that stays there, so that one
/// session does not change the file between the reading and the writing of another.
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

    /// Sets the model of the saved provider, if what is saved is still `provider` - the same
    /// provider, at the same address or in the same Region, with the same credential - whatever
    /// its model is. Another
    /// session of the client may have removed the file since this one has read or written it, or
    /// may have saved another provider there: what `? logout` has forgotten does not come back
    /// from here, and a provider does not get a model of another one. The file is read, compared
    /// and written under its lock, so nothing of this happens in between. Returns whether the
    /// model was saved.
    static bool saveModel(const AIConfiguration & provider, const String & model);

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
/// - A model server of the user's own, through the OpenAI-compatible API: Ollama or LM Studio on
///   this machine, when one answers, and Ollama on another machine, when `OLLAMA_HOST` names one.
///   Only a server on this machine is asked anything before it is chosen.
/// - An API key of Anthropic, of OpenAI or of the Gemini API of Google, typed with a bullet echoed
///   for every character.
/// - Amazon Bedrock, with the credentials of AWS that are found on this machine. The
///   client asks for the Region and for the model, and keeps these two, never a credential.
///
/// The choices are menus in the terminal (see `chooseInTerminal`): the arrow keys move the
/// selection, and Enter takes it.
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

    /// The keys of the menus and of the key prompt are read from the terminal `terminal_fd`, the
    /// answers to the yes-or-no questions from `in`, which reads the same terminal line by line.
    AIProviderSetup(int terminal_fd_, ReadBuffer & in_, WriteBuffer & out_);

    /// Show the choices under `header` and set up the chosen one. Returns nothing if the user
    /// cancels.
    std::optional<Result> run(std::string_view header);

    using ModelList = VectorWithMemoryTracking<String>;

    /// A model server of the user's own.
    struct ModelServer
    {
        String name;
        /// The base URL of its OpenAI-compatible API, such as `http://127.0.0.1:11434/v1`.
        String base_url;
        /// Nothing while the server has not been asked for them: a server on another machine is
        /// asked only once the user chooses it.
        std::optional<ModelList> models;
    };

    /// The model ids of the answer of `GET /v1/models`, or nothing if the text is not such an
    /// answer. Ids that cannot be shown in a terminal as they are (control characters, the C1
    /// controls among them, bytes that are not UTF-8, an excessive length) are left out. Exposed
    /// for tests.
    static std::optional<ModelList> parseModelList(const String & response);

    /// Where the Ollama server is: the `OLLAMA_HOST` environment variable in the forms Ollama
    /// takes it (`host`, `host:port`, `scheme://host:port`; an unspecified address means this
    /// machine), `127.0.0.1:11434` by default. Exposed for tests.
    static String getOllamaURL(const char * ollama_host);

    /// Whether the server at `url` is on this machine, as far as its address tells without a
    /// name being looked up: a loopback address, or `localhost`. Only such a server is asked for
    /// its models while the choices are put together: a request to another machine is not sent
    /// before the user chooses that server. Exposed for tests.
    static bool isOnThisMachine(const String & url);

    /// Quote a string so that `/bin/sh` takes it as one word. Exposed for tests.
    static String quoteForShell(std::string_view text);

    /// Show `models` under `header` as a menu and let the user choose one. What the user types
    /// narrows the menu down to the models with it in their names. `current` is the model in
    /// use: it is marked in the menu, and the menu opens at it. Returns nothing if the user does
    /// not choose.
    std::optional<String> chooseModel(std::string_view header, const ModelList & models, const String & current);

    /// Put the models of the newest generation first: by the version in the name (`gpt-6.2-sol`
    /// is 6.2, `claude-opus-5-5` is 5.5; the date of a snapshot is not a version, and neither is
    /// a size such as the `27b` of `gemma-3-27b-it`), the higher the earlier, and for the same
    /// version the shorter name first, which is the alias of the dated snapshots. Exposed for
    /// tests.
    static void sortModelsByVersion(ModelList & models);

    /// Keep the models with `name_part` in their names, whatever the case of the letters.
    /// Exposed for tests.
    static void keepModelsWithNamePart(ModelList & models, std::string_view name_part);

private:
    struct Option
    {
        enum class Kind : uint8_t
        {
            AnthropicCLI,
            ModelServer,
            AnthropicKey,
            OpenAIKey,
            GoogleKey,
            Bedrock,
        };

        Kind kind;
        /// The line of the option in the menu, and what is shown under the menu while the option
        /// is selected.
        String label;
        String description;
        /// For `AnthropicCLI`: the path of the tool.
        String path;
        /// For `ModelServer`.
        ModelServer server;
        /// For `AnthropicKey` and `OpenAIKey`: where the key is sent when it is not the provider
        /// itself, which is the address of the `ANTHROPIC_BASE_URL` or of the `OPENAI_BASE_URL`
        /// environment variable.
        String base_url;
    };

    [[nodiscard]] VectorWithMemoryTracking<Option> findOptions() const;

    /// Returns nothing if the option was given up (no key was typed, the sign-in was declined);
    /// throws if it does not work.
    std::optional<AIConfiguration> setUp(const Option & option);
    std::optional<AIConfiguration> setUpAnthropicCLI(const String & path);
    std::optional<AIConfiguration> setUpModelServer(const ModelServer & server);
    /// `key_title` is how the key is called in the prompt: `OpenAI` for `OpenAI API key: `.
    /// `keys_url` is where a key of the provider is created.
    std::optional<AIConfiguration> setUpAPIKey(
        const String & provider_name, const String & key_title, std::string_view keys_url, const Option & option);
    std::optional<AIConfiguration> setUpBedrock();

    bool askToSave(const Option & option);

    /// Show `prompt` and read the line that the user types as the answer, without the whitespace
    /// around it. Returns nothing if the input has ended instead.
    std::optional<String> readLine(const String & prompt);

    /// The menu of `models`, with `current` marked as the one in use. The menu opens at it, or at
    /// `suggested` when there is no model in use. Returns the index of the chosen model, or
    /// nothing if the user does not choose.
    std::optional<size_t> chooseAmongModels(const ModelList & models, const String & current, const String & suggested = {});

    const int terminal_fd;
    ReadBuffer & in;
    WriteBuffer & out;
};

}
