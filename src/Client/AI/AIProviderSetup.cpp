#include <Client/AI/AIProviderSetup.h>

#include <Client/AI/AIClientFactory.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/XDGBaseDirectories.h>
#include <IO/Ask.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>

#include <Poco/AutoPtr.h>
#include <Poco/Exception.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Timespan.h>
#include <Poco/URI.h>
#include <Poco/Util/XMLConfiguration.h>

#include <readpassphrase/readpassphrase.h>

#include <fmt/format.h>

#include <algorithm>
#include <charconv>
#include <cstdlib>
#include <istream>

#include <fcntl.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char ** environ;

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_CREATE_CHILD_PROCESS;
extern const int CANNOT_WAITPID;
extern const int CHILD_WAS_NOT_EXITED_NORMALLY;
}

namespace
{

constexpr auto ANTHROPIC_KEYS_URL = "https://platform.claude.com/settings/keys";
constexpr auto OPENAI_KEYS_URL = "https://platform.openai.com/api-keys";

constexpr auto OLLAMA_DEFAULT_HOST = "127.0.0.1";
constexpr UInt16 OLLAMA_DEFAULT_PORT = 11434;
constexpr auto LM_STUDIO_URL = "http://127.0.0.1:1234";

/// A local server answers at once, and a menu must not wait for one that does not.
constexpr Poco::Timespan::TimeDiff MODEL_SERVER_TIMEOUT_MICROSECONDS = 1'000'000;
constexpr size_t MAX_MODEL_LIST_BYTES = 1 << 20;
constexpr size_t MAX_MODEL_NAME_BYTES = 200;
constexpr size_t MAX_MODELS_SHOWN = 20;
constexpr size_t MAX_ANT_SCRIPT_BYTES_READ = 1 << 16;

/// A local model server takes no key, but the client of the OpenAI API always sends one. A
/// placeholder is set, so that a real key from the environment is never sent there instead.
constexpr auto KEY_FOR_SERVER_WITHOUT_KEYS = "not-needed";

const char * getFromEnvironment(const char * name)
{
    const char * value = std::getenv(name); // NOLINT(concurrency-mt-unsafe)
    return (value != nullptr && *value != '\0') ? value : nullptr;
}

void writeXMLElement(WriteBuffer & out, std::string_view name, const String & value)
{
    if (value.empty())
        return;

    writeString("        <", out);
    writeString(name, out);
    writeChar('>', out);
    writeXMLStringForTextElement(value, out);
    writeString("</", out);
    writeString(name, out);
    writeString(">\n", out);
}

/// The models of the server at `url`, or nothing if no model server answers there.
std::optional<AIProviderSetup::ModelList> listModelsOfServer(const String & url)
{
    try
    {
        Poco::URI uri(url);
        Poco::Net::HTTPClientSession session(uri.getHost(), uri.getPort());
        session.setTimeout(Poco::Timespan(MODEL_SERVER_TIMEOUT_MICROSECONDS));

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, "/v1/models", Poco::Net::HTTPRequest::HTTP_1_1);
        session.sendRequest(request);

        Poco::Net::HTTPResponse response;
        std::istream & body = session.receiveResponse(response);
        if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
            return {};

        String text;
        char buffer[4096];
        while (body.good() && text.size() <= MAX_MODEL_LIST_BYTES)
        {
            body.read(buffer, sizeof(buffer));
            text.append(buffer, body.gcount());
        }

        if (text.size() > MAX_MODEL_LIST_BYTES)
            return {};

        return AIProviderSetup::parseModelList(text);
    }
    catch (const Poco::Exception &)
    {
        /// Nothing listens there, or what listens does not speak HTTP: there is no server to offer.
        return {};
    }
}

/// Whether the program is Apache Ant, the build tool, which has the same name as the tool of
/// Anthropic. The program is not run to find out, because nothing is run before the user chooses
/// it: Apache Ant is started by a shell script, which names it.
bool isApacheAnt(const String & path)
{
    String head;
    try
    {
        ReadBufferFromFile file(path);
        head.resize(MAX_ANT_SCRIPT_BYTES_READ);
        head.resize(file.read(head.data(), head.size()));
    }
    catch (const Exception &)
    {
        /// A program that can be run but not read is not a script: whether it is the tool of
        /// Anthropic is checked when it is chosen.
        return false;
    }

    return head.starts_with("#!") && (head.contains("Apache") || head.contains("ANT_HOME"));
}

/// Make sure the chosen program is the command-line tool of Anthropic. Apache Ant either does not
/// take `--version` or names itself in the answer.
void checkAnthropicCLI(const String & path)
{
    const auto result = AIClientFactory::runCommand(AIProviderSetup::quoteForShell(path) + " --version");
    if (result.exit_code != 0 || result.output.contains("Apache") || result.errors.contains("Apache"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The program {} is not the command-line tool of Anthropic: `{} --version` {}",
            path, path, result.exit_code != 0 ? fmt::format("exited with code {}", result.exit_code) : String("names Apache"));
}

/// The `ant` tool of Anthropic among the programs of `PATH`, by its full path: the name alone
/// could run another program later, when `PATH` is different.
std::optional<String> findAnthropicCLI()
{
    const char * path_variable = getFromEnvironment("PATH");
    if (!path_variable)
        return {};

    std::string_view directories(path_variable);
    while (!directories.empty())
    {
        const auto end = directories.find(':');
        const auto directory = directories.substr(0, end);
        directories = end == std::string_view::npos ? std::string_view() : directories.substr(end + 1);

        /// A relative directory depends on where the client is started from.
        if (!directory.starts_with('/'))
            continue;

        String candidate = (fs::path(directory) / "ant").string();
        std::error_code ec;
        if (0 != ::access(candidate.c_str(), X_OK) || !fs::is_regular_file(candidate, ec))
            continue;

        if (!isApacheAnt(candidate))
            return candidate;
    }

    return {};
}

/// Whether `ant auth login` has to print the address of the sign-in page instead of opening it:
/// in an SSH session a browser of this machine is not in front of the user, and without a
/// display there is none.
bool cannotOpenBrowser()
{
    if (getFromEnvironment("SSH_CONNECTION") || getFromEnvironment("SSH_TTY"))
        return true;

#if defined(OS_DARWIN)
    return false;
#else
    return !getFromEnvironment("DISPLAY") && !getFromEnvironment("WAYLAND_DISPLAY");
#endif
}

/// Run `command` with `/bin/sh`, on the terminal of the client: it talks to the user itself.
int runInteractiveCommand(const String & command)
{
    pid_t pid = 0;
    const char * argv[] = {"sh", "-c", command.c_str(), nullptr};
    if (const int error = posix_spawn(&pid, "/bin/sh", nullptr, nullptr, const_cast<char * const *>(argv), environ))
        ErrnoException::throwWithErrno(ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, error, "Cannot run `{}`", command);

    int status = 0;
    while (-1 == waitpid(pid, &status, 0))
    {
        if (errno != EINTR)
            throw ErrnoException(ErrorCodes::CANNOT_WAITPID, "Cannot wait for `{}`", command);
    }

    return WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status);
}

/// A number from 1 to `max`, if the text is one.
std::optional<size_t> parseChoice(std::string_view text, size_t max)
{
    size_t number = 0;
    const auto [end, error] = std::from_chars(text.data(), text.data() + text.size(), number);
    if (error != std::errc() || end != text.data() + text.size() || number == 0 || number > max)
        return {};
    return number;
}

/// The version in the name of a model: the numbers of the first place where a number is written,
/// with the ones that follow it after a `.` or a `-`. A number of four digits or more is the date
/// of a snapshot, and it ends the version.
VectorWithMemoryTracking<UInt64> getVersionOfModel(std::string_view name)
{
    VectorWithMemoryTracking<UInt64> version;

    size_t pos = 0;
    while (pos < name.size() && !isNumericASCII(name[pos]))
        ++pos;

    while (pos < name.size() && isNumericASCII(name[pos]))
    {
        const size_t begin = pos;
        while (pos < name.size() && isNumericASCII(name[pos]))
            ++pos;

        if (pos - begin >= 4)
            break;

        UInt64 number = 0;
        std::from_chars(name.data() + begin, name.data() + pos, number);
        version.push_back(number);

        /// `6.2`, `5-5`: the next number is a part of the version when only a separator is between them.
        if (pos + 1 < name.size() && (name[pos] == '.' || name[pos] == '-') && isNumericASCII(name[pos + 1]))
            ++pos;
        else
            break;
    }

    return version;
}

}

fs::path AISavedProvider::getPath()
{
    const auto directory = XDGBaseDirectories::getConfigurationHome();
    return directory.empty() ? fs::path() : directory / "ai.xml";
}

std::optional<AIConfiguration> AISavedProvider::load()
{
    const auto path = getPath();
    if (path.empty() || !fs::exists(path))
        return {};

    String reason;
    try
    {
        Poco::AutoPtr<Poco::Util::XMLConfiguration> config(new Poco::Util::XMLConfiguration(path.string()));
        AIConfiguration provider = AIClientFactory::loadConfiguration(*config);
        if (!provider.provider.empty())
            return provider;
        reason = "there is no `ai.provider` in it";
    }
    catch (const Exception & e)
    {
        reason = e.message();
    }
    catch (const Poco::Exception & e)
    {
        reason = e.displayText();
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Cannot use the AI provider saved in {}: {}. Type `? login` to set a provider up again, or `? logout` to remove the file",
        path.string(), reason);
}

void AISavedProvider::save(const AIConfiguration & provider)
{
    const auto path = getPath();
    if (path.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Cannot save the AI provider: there is no home directory (neither `XDG_CONFIG_HOME` nor `HOME` is set)");

    fs::create_directories(path.parent_path());

    /// The file is written beside the final one and moved over it: the saved provider is either
    /// the old one or the new one, and the file is created with its final permissions, so its
    /// contents are never readable by other users.
    auto temporary_path = path;
    temporary_path += ".tmp";
    fs::remove(temporary_path);

    {
        WriteBufferFromFile file(temporary_path.string(), 4096, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, /*throttler_=*/ {}, 0600);
        writeString(
            "<!-- The AI provider of the `?` command of clickhouse-client, set up with `? login`.\n"
            "     `? logout` removes this file. The settings are those of the `ai` section of the\n"
            "     client configuration, which takes precedence when it has `provider`. -->\n"
            "<clickhouse>\n"
            "    <ai>\n",
            file);
        writeXMLElement(file, "provider", provider.provider);
        writeXMLElement(file, "api_key", provider.api_key);
        writeXMLElement(file, "auth_token", provider.auth_token);
        writeXMLElement(file, "api_key_command", provider.api_key_command);
        writeXMLElement(file, "auth_token_command", provider.auth_token_command);
        writeXMLElement(file, "base_url", provider.base_url);
        writeXMLElement(file, "model", provider.model);
        writeString(
            "    </ai>\n"
            "</clickhouse>\n",
            file);
        file.finalize();
    }

    fs::rename(temporary_path, path);
}

bool AISavedProvider::remove()
{
    const auto path = getPath();
    return !path.empty() && fs::remove(path);
}

AIProviderSetup::AIProviderSetup(ReadBuffer & in_, WriteBuffer & out_)
    : in(in_)
    , out(out_)
{
}

std::optional<AIProviderSetup::ModelList> AIProviderSetup::parseModelList(const String & response)
{
    try
    {
        const auto object = Poco::JSON::Parser().parse(response).extract<Poco::JSON::Object::Ptr>();
        if (!object)
            return {};

        const auto data = object->getArray("data");
        if (!data)
            return {};

        ModelList models;
        for (unsigned i = 0; i < data->size(); ++i)
        {
            const auto model = data->getObject(i);
            if (!model || !model->has("id"))
                continue;

            /// The name is printed to the terminal and comes from whatever answers on the port.
            const String id = model->getValue<String>("id");
            if (id.empty() || id.size() > MAX_MODEL_NAME_BYTES || std::ranges::any_of(id, isControlOrDeleteASCII))
                continue;

            models.push_back(id);
        }

        return models;
    }
    catch (const Poco::Exception &)
    {
        /// Not a list of models: another kind of server listens on the port.
        return {};
    }
}

String AIProviderSetup::getOllamaURL(const char * ollama_host)
{
    String scheme = "http";
    String address(trimWhitespace(ollama_host ? std::string_view(ollama_host) : std::string_view()));

    if (const auto pos = address.find("://"); pos != String::npos)
    {
        scheme = address.substr(0, pos);
        address = address.substr(pos + 3);
    }

    String host = OLLAMA_DEFAULT_HOST;
    UInt16 port = OLLAMA_DEFAULT_PORT;

    if (!address.empty())
    {
        try
        {
            /// A scheme without a default port, so that a port that is not written reads as 0.
            Poco::URI uri("ollama://" + address);
            if (uri.getPort())
                port = uri.getPort();

            /// The server listens on the unspecified address when it serves other machines too.
            if (uri.getHost() == "::")
                host = "::1";
            else if (!uri.getHost().empty() && uri.getHost() != "0.0.0.0")
                host = uri.getHost();
        }
        catch (const Poco::Exception &)
        {
            /// Not an address: Ollama does not work with it either, so there is no server to look for.
            return {};
        }
    }

    /// The setup asks the server in plain HTTP, as a server on this machine is reached.
    if (scheme != "http")
        return {};

    Poco::URI result;
    result.setScheme(scheme);
    result.setHost(host);
    result.setPort(port);
    return result.toString();
}

String AIProviderSetup::quoteForShell(std::string_view text)
{
    String result = "'";
    for (const char c : text)
    {
        if (c == '\'')
            result += "'\\''";
        else
            result += c;
    }
    result += '\'';
    return result;
}

VectorWithMemoryTracking<AIProviderSetup::Option> AIProviderSetup::findOptions() const
{
    VectorWithMemoryTracking<Option> options;

    if (const auto path = findAnthropicCLI())
        options.push_back(Option{
            .kind = Option::Kind::AnthropicCLI,
            .label = fmt::format("Anthropic: the sign-in of the `ant` command-line tool ({}), a Claude Console account billed as API usage", *path),
            .path = *path,
            .server = {}});

    VectorWithMemoryTracking<std::pair<String, String>> servers;
    if (const auto ollama_url = getOllamaURL(getFromEnvironment("OLLAMA_HOST")); !ollama_url.empty())
        servers.emplace_back("Ollama", ollama_url);
    servers.emplace_back("LM Studio", LM_STUDIO_URL);

    for (const auto & [name, url] : servers)
    {
        auto models = listModelsOfServer(url);
        if (!models)
            continue;

        const String models_note = models->empty()
            ? "no models yet"
            : fmt::format("{} model{}", models->size(), models->size() == 1 ? "" : "s");

        options.push_back(Option{
            .kind = Option::Kind::ModelServer,
            .label = fmt::format("{} at {}, a model server of your own ({})", name, url, models_note),
            .path = {},
            .server = ModelServer{.name = name, .base_url = url + "/v1", .models = std::move(*models)}});
    }

    options.push_back(Option{
        .kind = Option::Kind::AnthropicKey,
        .label = fmt::format("Anthropic: an API key (create one at {})", ANTHROPIC_KEYS_URL),
        .path = {},
        .server = {}});

    options.push_back(Option{
        .kind = Option::Kind::OpenAIKey,
        .label = fmt::format("OpenAI: an API key (create one at {})", OPENAI_KEYS_URL),
        .path = {},
        .server = {}});

    return options;
}

std::optional<String> AIProviderSetup::readLine(const String & prompt)
{
    /// A failed read cancels `in`, and nothing can be read from it after that.
    if (in.isCanceled())
        return {};

    writeString(prompt, out);
    out.next();

    String line;
    readStringUntilNewlineInto(line, in);
    /// Checked before the newline is consumed, so that an empty line (Enter) is told from the end
    /// of the input (Ctrl+D), which is not an answer.
    const bool input_ended = in.eof();
    skipToNextLineOrEOF(in);

    if (line.empty() && input_ended)
        return {};
    return line;
}

std::optional<AIProviderSetup::Result> AIProviderSetup::run(std::string_view header)
{
    const auto options = findOptions();

    while (true)
    {
        writeString(header, out);
        writeString("\n\n", out);
        for (size_t i = 0; i < options.size(); ++i)
            writeString(fmt::format("  {}. {}\n", i + 1, options[i].label), out);
        writeString(
            "  0. Cancel\n"
            "\n"
            "The agent sends your questions, your recent queries with their results and errors, and what it\n"
            "looks up in the schema to the provider you choose.\n"
            "\n",
            out);

        std::optional<size_t> choice;
        while (!choice)
        {
            const auto answer = readLine("Your choice [0]: ");
            if (!answer)
                return {};

            const auto text = trimWhitespace(*answer);
            if (text.empty() || text == "0")
                return {};

            choice = parseChoice(text, options.size());
            if (!choice)
                writeString(fmt::format("Type a number from 0 to {}.\n", options.size()), out);
        }

        const Option & option = options[*choice - 1];

        std::optional<AIConfiguration> provider;
        try
        {
            provider = setUp(option);
        }
        catch (const Exception & e)
        {
            /// The choice does not work: say why and let the user make another one.
            writeString(fmt::format("\n{}\n", e.message()), out);
        }

        if (provider)
            return Result{.provider = std::move(*provider), .save = askToSave(option)};

        writeChar('\n', out);
    }
}

std::optional<AIConfiguration> AIProviderSetup::setUp(const Option & option)
{
    switch (option.kind)
    {
        case Option::Kind::AnthropicCLI:
            return setUpAnthropicCLI(option.path);
        case Option::Kind::ModelServer:
            return setUpModelServer(option.server);
        case Option::Kind::AnthropicKey:
            return setUpAPIKey("anthropic", "Anthropic");
        case Option::Kind::OpenAIKey:
            return setUpAPIKey("openai", "OpenAI");
    }
}

std::optional<AIConfiguration> AIProviderSetup::setUpAnthropicCLI(const String & path)
{
    /// The tool prints a short-lived access token and renews it when needed, so the command is
    /// what the client keeps, and it is run again whenever a token is needed.
    checkAnthropicCLI(path);

    const String command = quoteForShell(path) + " auth print-credentials --access-token";

    String reason;
    try
    {
        AIClientFactory::runCredentialCommand(command);
    }
    catch (const Exception & e)
    {
        reason = e.message();
    }

    if (!reason.empty())
    {
        String login_command = quoteForShell(path) + " auth login";
        if (cannotOpenBrowser())
            login_command += " --no-browser";

        writeString(fmt::format("\nThe `ant` tool has no sign-in to use. {}\n", reason), out);
        if (!ask(fmt::format("Run `{}` now, to sign in with your Claude Console account? [Y/n] ", login_command), in, out, /*default_yes=*/ true))
            return {};

        writeChar('\n', out);
        out.next();

        if (const int exit_code = runInteractiveCommand(login_command))
            throw Exception(ErrorCodes::CHILD_WAS_NOT_EXITED_NORMALLY, "`{}` exited with code {}", login_command, exit_code);

        /// Throws if there is still no token: the sign-in did not work.
        AIClientFactory::runCredentialCommand(command);
    }

    AIConfiguration provider;
    provider.provider = "anthropic";
    provider.auth_token_command = command;
    return provider;
}

std::optional<AIConfiguration> AIProviderSetup::setUpModelServer(const ModelServer & server)
{
    if (server.models.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "{} has no models yet. Add a model to it and type `? login` again", server.name);

    String model = server.models.front();
    if (server.models.size() > 1)
    {
        const size_t shown = std::min(server.models.size(), MAX_MODELS_SHOWN);

        writeString(fmt::format("\nThe models of {} (the agent needs one that can call tools):\n\n", server.name), out);
        for (size_t i = 0; i < shown; ++i)
            writeString(fmt::format("  {}. {}\n", i + 1, server.models[i]), out);
        if (shown < server.models.size())
            writeString(fmt::format("  ... and {} more: type the name of one.\n", server.models.size() - shown), out);
        writeChar('\n', out);

        const auto chosen = readModelChoice(server.models, shown, "Model, by number or by name [1]: ");
        if (!chosen)
            return {};
        if (!chosen->empty())
            model = *chosen;
    }

    AIConfiguration provider;
    provider.provider = "openai";
    provider.base_url = server.base_url;
    provider.api_key = KEY_FOR_SERVER_WITHOUT_KEYS;
    provider.model = model;
    return provider;
}

std::optional<String> AIProviderSetup::readModelChoice(const ModelList & models, size_t shown, const String & prompt)
{
    while (true)
    {
        const auto answer = readLine(prompt);
        if (!answer)
            return {};

        const auto text = trimWhitespace(*answer);
        if (text.empty())
            return String();

        if (const auto number = parseChoice(text, shown))
            return models[*number - 1];

        if (std::ranges::find(models, text) != models.end())
            return String(text);

        writeString("There is no such model.\n", out);
    }
}

std::optional<String> AIProviderSetup::chooseModel(std::string_view header, const ModelList & models, const String & current)
{
    const size_t shown = std::min(models.size(), MAX_MODELS_SHOWN);

    writeString(header, out);
    writeString("\n\n", out);
    for (size_t i = 0; i < shown; ++i)
        writeString(fmt::format("  {}. {}{}\n", i + 1, models[i], models[i] == current ? " (in use)" : ""), out);
    if (shown < models.size())
        writeString(
            fmt::format("  ... and {} more: type the name of one, or `? model <part of a name>` for the models with it in their names.\n",
                models.size() - shown),
            out);
    writeChar('\n', out);

    auto chosen = readModelChoice(
        models, shown, current.empty() ? String("Model, by number or by name: ") : fmt::format("Model, by number or by name [{}]: ", current));
    if (!chosen || chosen->empty())
        return {};
    return chosen;
}

void AIProviderSetup::sortModelsByVersion(ModelList & models)
{
    VectorWithMemoryTracking<std::pair<VectorWithMemoryTracking<UInt64>, String>> with_versions;
    with_versions.reserve(models.size());
    for (auto & model : models)
    {
        auto version = getVersionOfModel(model);
        with_versions.emplace_back(std::move(version), std::move(model));
    }

    std::ranges::sort(with_versions, [](const auto & lhs, const auto & rhs)
    {
        if (lhs.first != rhs.first)
            return lhs.first > rhs.first;
        if (lhs.second.size() != rhs.second.size())
            return lhs.second.size() < rhs.second.size();
        return lhs.second < rhs.second;
    });

    for (size_t i = 0; i < models.size(); ++i)
        models[i] = std::move(with_versions[i].second);
}

void AIProviderSetup::keepModelsWithNamePart(ModelList & models, std::string_view name_part)
{
    auto same_letter = [](char lhs, char rhs)
    {
        return (isAlphaASCII(lhs) ? toLowerIfAlphaASCII(lhs) : lhs) == (isAlphaASCII(rhs) ? toLowerIfAlphaASCII(rhs) : rhs);
    };

    std::erase_if(models, [&](const String & model) { return std::ranges::search(model, name_part, same_letter).empty(); });
}

std::optional<AIConfiguration> AIProviderSetup::setUpAPIKey(const String & provider_name, const String & provider_title)
{
    writeChar('\n', out);
    out.next();

    /// Read from the terminal, with the echo turned off.
    char buffer[4096] = {};
    const String prompt = fmt::format("{} API key (what you type or paste is not shown): ", provider_title);
    const char * typed = readpassphrase(prompt.c_str(), buffer, sizeof(buffer), 0);
    if (!typed)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot read the key: there is no terminal to read it from");

    const String key(trimWhitespace(typed));
    if (key.empty())
    {
        writeString("No key was entered.\n", out);
        return {};
    }

    AIConfiguration provider;
    provider.provider = provider_name;
    provider.api_key = key;
    return provider;
}

bool AIProviderSetup::askToSave(const Option & option)
{
    const auto path = AISavedProvider::getPath();
    if (path.empty())
        return false;

    String question;
    switch (option.kind)
    {
        case Option::Kind::AnthropicCLI:
            question = fmt::format(
                "Remember this for future sessions in {}? The command that prints a token is saved, never a token. [Y/n] ", path.string());
            break;
        case Option::Kind::ModelServer:
            question = fmt::format("Remember this for future sessions in {}? [Y/n] ", path.string());
            break;
        case Option::Kind::AnthropicKey:
        case Option::Kind::OpenAIKey:
            question = fmt::format("Save the key for future sessions in {}? Only you can read the file. [Y/n] ", path.string());
            break;
    }

    writeChar('\n', out);
    return ask(question, in, out, /*default_yes=*/ true);
}

}
