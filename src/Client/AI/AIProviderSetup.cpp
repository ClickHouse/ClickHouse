#include <Client/AI/AIProviderSetup.h>
#include <base/clickhouseGetEnv.h>

#include <Client/AI/AIAgentDisplay.h>
#include <Client/AI/AIAgentTransport.h>
#include <Client/AI/AIClientFactory.h>
#include <Client/ScopedDefaultSIGTSTP.h>
#include <Client/TerminalPrompts.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/XDGBaseDirectories.h>
#include <Common/getRandomASCIIString.h>
#include <IO/Ask.h>
#include <IO/HTTP/HTTPClientIO.h>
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
#include <Poco/Net/IPAddress.h>
#include <Poco/String.h>
#include <Poco/Timespan.h>
#include <Poco/URI.h>
#include <Poco/Util/XMLConfiguration.h>

#include <fmt/format.h>

#include <algorithm>
#include <charconv>
#include <cstdlib>

#include <fcntl.h>
#include <spawn.h>
#include <sys/file.h>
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
extern const int CANNOT_OPEN_FILE;
extern const int CANNOT_WAITPID;
extern const int CHILD_WAS_NOT_EXITED_NORMALLY;
}

namespace
{

constexpr auto ANTHROPIC_KEYS_URL = "https://platform.claude.com/settings/keys";
constexpr auto OPENAI_KEYS_URL = "https://platform.openai.com/api-keys";
constexpr auto GOOGLE_KEYS_URL = "https://aistudio.google.com/apikey";

constexpr auto ANTHROPIC_BASE_URL_VARIABLE = "ANTHROPIC_BASE_URL";
constexpr auto OPENAI_BASE_URL_VARIABLE = "OPENAI_BASE_URL";

constexpr auto OLLAMA_DEFAULT_HOST = "127.0.0.1";
constexpr UInt16 OLLAMA_DEFAULT_PORT = 11434;
constexpr auto LM_STUDIO_URL = "http://127.0.0.1:1234";

/// A server on this machine answers at once, and a menu must not wait for one that does not.
constexpr Poco::Timespan::TimeDiff LOCAL_MODEL_SERVER_TIMEOUT_MICROSECONDS = 1'000'000;
/// A server on another machine is asked when the user has chosen it, so it is given more time.
constexpr Poco::Timespan::TimeDiff CHOSEN_MODEL_SERVER_TIMEOUT_MICROSECONDS = 5'000'000;
constexpr size_t MAX_MODEL_LIST_BYTES = 1 << 20;
constexpr size_t MAX_MODEL_NAME_BYTES = 200;
constexpr size_t MAX_ANT_SCRIPT_BYTES_READ = 1 << 16;

/// A local model server takes no key, but the client of the OpenAI API always sends one. A
/// placeholder is set, so that a real key from the environment is never sent there instead.
constexpr auto KEY_FOR_SERVER_WITHOUT_KEYS = "not-needed";

const char * getFromEnvironment(const char * name)
{
    const char * value = clickhouseGetEnv(name);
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

/// The models of the server with the OpenAI-compatible API at `base_url`, or nothing if no model
/// server answers there.
std::optional<AIProviderSetup::ModelList> listModelsOfServer(const String & base_url, Poco::Timespan::TimeDiff timeout_microseconds)
{
    try
    {
        Poco::URI uri(base_url);
        Poco::Net::HTTPClientSession session(uri.getHost(), uri.getPort());
        session.setTimeout(Poco::Timespan(timeout_microseconds));

        Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, uri.getPath() + "/models", Poco::Net::HTTPRequest::HTTP_1_1);
        sendHTTPRequest(session, request)->finalize();

        Poco::Net::HTTPResponse response;
        auto body = receiveHTTPResponse(session, response);
        if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
            return {};

        String text;
        char buffer[4096];
        while (text.size() <= MAX_MODEL_LIST_BYTES)
        {
            const size_t size = body->readBig(buffer, sizeof(buffer));
            text.append(buffer, size);
            /// A short read is the end of the body.
            if (size < sizeof(buffer))
                break;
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
    ScopedDefaultSIGTSTP default_sigtstp;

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

/// A text that did not come from the client itself, as one line that is safe to print to a
/// terminal: a line of a menu.
String toLineOfMenu(const String & text)
{
    String line = AIAgentDisplay::sanitizeForTerminal(text);
    std::ranges::replace_if(line, [](char c) { return c == '\n' || c == '\t'; }, ' ');
    return line;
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
        if (pos + 1 >= name.size() || (name[pos] != '.' && name[pos] != '-') || !isNumericASCII(name[pos + 1]))
            break;

        /// A number with a letter right after it is a size, not a version: the `27b` of
        /// `gemma-3-27b-it`, the `16k` of `gpt-3.5-turbo-16k`.
        size_t next_end = pos + 1;
        while (next_end < name.size() && isNumericASCII(name[next_end]))
            ++next_end;
        if (next_end < name.size() && isAlphaASCII(name[next_end]))
            break;

        ++pos;
    }

    return version;
}

/// The file of the saved provider is shared by the sessions of the client, and a session may
/// read it, decide by what it has read, and write it: `? model` saves its model only into the
/// provider that the session uses. So a session holds this lock while it writes, replaces or
/// removes the file, and another session waits for it. It is a lock of a file beside the saved
/// one, which stays there. The saved file itself cannot be the one that is locked: every save
/// puts a new file in its place, and the lock would stay with the old one.
class SavedProviderLock
{
public:
    explicit SavedProviderLock(const fs::path & saved_path)
    {
        auto path = saved_path;
        path += ".lock";

        fd = ::open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0600);
        if (fd < 0)
            ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, path.string(), "Cannot open file {}", path.string());

        while (0 != flock(fd, LOCK_EX))
        {
            if (errno == EINTR)
                continue;

            const int error = errno;
            [[maybe_unused]] int closed = ::close(fd);
            ErrnoException::throwWithErrno(ErrorCodes::CANNOT_OPEN_FILE, error, "Cannot lock file {}", path.string());
        }
    }

    /// Closing the file lets the lock go.
    ~SavedProviderLock() { [[maybe_unused]] int closed = ::close(fd); }

    SavedProviderLock(const SavedProviderLock &) = delete;
    SavedProviderLock & operator=(const SavedProviderLock &) = delete;

private:
    int fd = -1;
};

/// Write `provider` to the file at `path`, under the lock of it.
void writeSavedProvider(const fs::path & path, const AIConfiguration & provider)
{
    /// The file is written beside the final one and moved over it: the saved provider is either
    /// the old one or the new one, and the file is created with its final permissions, so its
    /// contents are never readable by other users. The name of the temporary file is of this
    /// save alone, so that a file which a save has left behind - the client was killed in the
    /// middle of it - is not in the way of the next one.
    auto temporary_path = path;
    temporary_path += ".tmp." + getRandomASCIIString(16);

    WriteBufferFromFile file(temporary_path.string(), 4096, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, /*throttler_=*/ {}, 0600);
    try
    {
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
        writeXMLElement(file, "aws_region", provider.aws_region);
        writeXMLElement(file, "model", provider.model);
        writeString(
            "    </ai>\n"
            "</clickhouse>\n",
            file);
        file.finalize();

        fs::rename(temporary_path, path);
    }
    catch (...)
    {
        /// The file that this save has created is not left behind: it may hold a key.
        file.cancel();
        std::error_code error;
        fs::remove(temporary_path, error);
        throw;
    }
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

    /// Another session of the client may save at the same time: the one that saves last is the
    /// one saved.
    SavedProviderLock lock(path);
    writeSavedProvider(path, provider);
}

bool AISavedProvider::saveModel(const AIConfiguration & provider, const String & model)
{
    /// Without the file there is no saved provider, and nothing to lock.
    const auto path = getPath();
    if (path.empty() || !fs::exists(path))
        return false;

    /// What is read here, compared and written is one step for the other sessions: none of them
    /// saves or removes the provider in between.
    SavedProviderLock lock(path);

    auto saved = load();
    if (!saved)
        return false;

    /// Everything that the file holds but the model.
    for (const auto setting :
        {&AIConfiguration::provider,
         &AIConfiguration::api_key,
         &AIConfiguration::auth_token,
         &AIConfiguration::api_key_command,
         &AIConfiguration::auth_token_command,
         &AIConfiguration::base_url,
         &AIConfiguration::aws_region})
    {
        if ((*saved).*setting != provider.*setting)
            return false;
    }

    saved->model = model;
    writeSavedProvider(path, *saved);
    return true;
}

bool AISavedProvider::remove()
{
    const auto path = getPath();
    if (path.empty() || !fs::exists(path))
        return false;

    /// Not in the middle of what another session does with the file: see `saveModel`.
    SavedProviderLock lock(path);
    return fs::remove(path);
}

AIProviderSetup::AIProviderSetup(int terminal_fd_, ReadBuffer & in_, WriteBuffer & out_)
    : terminal_fd(terminal_fd_)
    , in(in_)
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
            if (id.empty() || id.size() > MAX_MODEL_NAME_BYTES || std::ranges::any_of(id, isControlOrDeleteASCII)
                || !AIAgentDisplay::isSafeForTerminal(id))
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

bool AIProviderSetup::isOnThisMachine(const String & url)
{
    String host;
    try
    {
        host = Poco::toLower(Poco::URI(url).getHost());
    }
    catch (const Poco::Exception &)
    {
        /// Not an address, so not one of this machine.
        return false;
    }

    if (host == "localhost")
        return true;

    Poco::Net::IPAddress address;
    return Poco::Net::IPAddress::tryParse(host, address) && address.isLoopback();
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
            .label = "Anthropic: the sign-in of the `ant` command-line tool",
            .description = fmt::format("A Claude Console account, billed as API usage. The tool is {}", toLineOfMenu(*path)),
            .path = *path,
            .server = {},
            .base_url = {}});

    VectorWithMemoryTracking<std::pair<String, String>> servers;
    if (const auto ollama_url = getOllamaURL(getFromEnvironment("OLLAMA_HOST")); !ollama_url.empty())
        servers.emplace_back("Ollama", ollama_url);
    servers.emplace_back("LM Studio", LM_STUDIO_URL);

    for (const auto & [name, url] : servers)
    {
        const String base_url = url + "/v1";

        std::optional<ModelList> models;
        String description;
        if (isOnThisMachine(url))
        {
            models = listModelsOfServer(base_url, LOCAL_MODEL_SERVER_TIMEOUT_MICROSECONDS);
            if (!models)
                continue;

            description = fmt::format(
                "A model server of your own, with {}",
                models->empty() ? "no models yet" : fmt::format("{} model{}", models->size(), models->size() == 1 ? "" : "s"));
        }
        else
        {
            /// The address is of another machine, and nothing is sent there before the user
            /// chooses it: it is offered as it is named, whether a server answers there or not.
            description = "A model server of your own on another machine. It is asked for its models once you choose it";
        }

        options.push_back(Option{
            .kind = Option::Kind::ModelServer,
            .label = fmt::format("{} at {}", name, toLineOfMenu(url)),
            .description = std::move(description),
            .path = {},
            .server = ModelServer{.name = name, .base_url = base_url, .models = std::move(models)},
            .base_url = {}});
    }

    /// A key of Anthropic or of OpenAI that is typed here goes where the `ANTHROPIC_BASE_URL` or
    /// the `OPENAI_BASE_URL` environment variable says, as it does when the key itself is in the
    /// environment (see `AIClientFactory::createClient`). The SDKs of these providers and the
    /// tools made with them follow the variable, so the one who has set it types a key of a
    /// gateway or of a compatible service, which the provider is not to see. The option names
    /// that address instead of the page where a key of the provider is created, so that the user
    /// sees where the key is sent before typing it.
    const auto add_key_option = [&](Option::Kind kind, std::string_view title, std::string_view keys_url, const char * variable, String base_url)
    {
        if (base_url.empty())
        {
            options.push_back(Option{
                .kind = kind,
                .label = fmt::format("{}: an API key", title),
                .description = fmt::format("A key is created at {}", keys_url),
                .path = {},
                .server = {},
                .base_url = {}});
            return;
        }

        options.push_back(Option{
            .kind = kind,
            .label = fmt::format("{} API at {}: an API key", title, toLineOfMenu(base_url)),
            .description = fmt::format(
                "The address is of the {} environment variable: the key and everything the agent sends go there", variable),
            .path = {},
            .server = {},
            .base_url = std::move(base_url)});
    };

    add_key_option(
        Option::Kind::AnthropicKey, "Anthropic", ANTHROPIC_KEYS_URL,
        ANTHROPIC_BASE_URL_VARIABLE, AIClientFactory::getBaseURLFromEnvironment(ANTHROPIC_BASE_URL_VARIABLE));

    /// The variable may as well name OpenAI itself.
    String openai_base_url = AIClientFactory::getBaseURLFromEnvironment(OPENAI_BASE_URL_VARIABLE);
    if (AIClientFactory::isOpenAIItself(openai_base_url))
        openai_base_url.clear();
    add_key_option(Option::Kind::OpenAIKey, "OpenAI", OPENAI_KEYS_URL, OPENAI_BASE_URL_VARIABLE, std::move(openai_base_url));

    options.push_back(Option{
        .kind = Option::Kind::GoogleKey,
        .label = "Google: an API key",
        .description = fmt::format("A key of the Gemini API is created at {}", GOOGLE_KEYS_URL),
        .path = {},
        .server = {},
        .base_url = {}});

    if (AIClientFactory::hasBedrock())
        options.push_back(Option{
            .kind = Option::Kind::Bedrock,
            .label = "Amazon Bedrock: the credentials of AWS",
            .description = "The credentials that the AWS tools use on this machine, or an API key of Amazon Bedrock in AWS_BEARER_TOKEN_BEDROCK",
            .path = {},
            .server = {},
            .base_url = {}});

    return options;
}

std::optional<AIProviderSetup::Result> AIProviderSetup::run(std::string_view header)
{
    const auto options = findOptions();

    TerminalMenu menu;
    for (const auto & option : options)
        menu.items.push_back({.text = option.label, .description = option.description});

    while (true)
    {
        writeString(header, out);
        writeString(
            "\n"
            "The agent sends your questions, your recent queries with their results and errors, and what it\n"
            "looks up in the schema to the provider you choose.\n"
            "\n",
            out);

        const auto choice = chooseInTerminal(terminal_fd, out, menu);
        if (!choice)
            return {};

        /// If the choice does not work out, the menu opens at it again.
        menu.selected = *choice;
        const Option & option = options[*choice];

        std::optional<AIConfiguration> provider;
        try
        {
            provider = setUp(option);
        }
        catch (const Exception & e)
        {
            /// The choice does not work: say why and let the user make another one. The reason
            /// may quote what a program or a server has answered.
            writeString(fmt::format("\n{}\n", AIAgentDisplay::sanitizeForTerminal(e.message())), out);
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
            return setUpAPIKey("anthropic", "Anthropic", ANTHROPIC_KEYS_URL, option);
        case Option::Kind::OpenAIKey:
            return setUpAPIKey("openai", "OpenAI", OPENAI_KEYS_URL, option);
        case Option::Kind::GoogleKey:
            return setUpAPIKey("google", "Gemini", GOOGLE_KEYS_URL, option);
        case Option::Kind::Bedrock:
            return setUpBedrock();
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

        writeString(fmt::format("\nThe `ant` tool has no sign-in to use. {}\n", AIAgentDisplay::sanitizeForTerminal(reason)), out);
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
    /// A server on another machine has not been asked for its models yet: it is chosen now.
    std::optional<ModelList> models_asked_now;
    if (!server.models)
    {
        models_asked_now = listModelsOfServer(server.base_url, CHOSEN_MODEL_SERVER_TIMEOUT_MICROSECONDS);
        if (!models_asked_now)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} does not answer at {}", server.name, toLineOfMenu(server.base_url));
    }
    const ModelList & models = server.models ? *server.models : *models_asked_now;

    if (models.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "{} has no models yet. Add a model to it and type `? login` again", server.name);

    String model = models.front();
    if (models.size() > 1)
    {
        writeString(fmt::format("\nThe models of {} (the agent needs one that can call tools):\n\n", server.name), out);

        const auto chosen = chooseAmongModels(models, /*current=*/ {});
        if (!chosen)
            return {};
        model = models[*chosen];
    }

    AIConfiguration provider;
    provider.provider = "openai";
    provider.base_url = server.base_url;
    provider.api_key = KEY_FOR_SERVER_WITHOUT_KEYS;
    provider.model = model;
    return provider;
}

std::optional<size_t> AIProviderSetup::chooseAmongModels(const ModelList & models, const String & current, const String & suggested)
{
    TerminalMenu menu;
    menu.search = true;
    menu.items.reserve(models.size());
    bool has_model_in_use = false;
    for (size_t i = 0; i < models.size(); ++i)
    {
        const bool in_use = models[i] == current;
        menu.items.push_back({.text = toLineOfMenu(models[i]) + (in_use ? " (in use)" : ""), .description = {}});
        if (in_use)
        {
            menu.selected = i;
            has_model_in_use = true;
        }
        else if (!has_model_in_use && models[i] == suggested)
            menu.selected = i;
    }
    return chooseInTerminal(terminal_fd, out, menu);
}

std::optional<String> AIProviderSetup::chooseModel(std::string_view header, const ModelList & models, const String & current)
{
    writeString(header, out);
    writeString("\n\n", out);

    const auto chosen = chooseAmongModels(models, current);
    if (!chosen)
        return {};
    return models[*chosen];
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

std::optional<AIConfiguration> AIProviderSetup::setUpAPIKey(
    const String & provider_name, const String & key_title, std::string_view keys_url, const Option & option)
{
    /// The menu, where this was said under the option, is not on the screen anymore: where a key
    /// is created, or - when it is not the provider itself - where the key is sent.
    if (option.base_url.empty())
        writeString(fmt::format("\nA key is created at {}\n\n", keys_url), out);
    else
        writeString(fmt::format("\n{}\n\n", option.description), out);

    /// The key is not shown: a bullet is echoed for every character of it.
    const auto typed = readSecretInTerminal(terminal_fd, out, fmt::format("{} API key: ", key_title));
    if (!typed)
        return {};

    const String key(trimWhitespace(*typed));
    if (key.empty())
    {
        writeString("No key was entered.\n", out);
        return {};
    }

    /// The address is kept with the key: the key is of that address, in this session and - if it
    /// is saved - in the next ones, whatever the environment says then.
    AIConfiguration provider;
    provider.provider = provider_name;
    provider.api_key = key;
    provider.base_url = option.base_url;
    return provider;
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
    /// Checked before the newline is consumed: an empty line that was completed with Enter is an
    /// answer, and the end of the input (Ctrl+D) is not.
    const bool input_ended = in.eof();
    skipToNextLineOrEOF(in);

    if (line.empty() && input_ended)
        return {};

    return String(trimWhitespace(line));
}

std::optional<AIConfiguration> AIProviderSetup::setUpBedrock()
{
    /// The menu, where this was said in a line, is not on the screen anymore.
    writeString(
        "\n"
        "Amazon Bedrock is asked with the credentials of AWS that are found on this machine: in the environment,\n"
        "in the shared configuration files of AWS, or as the role of the machine. An API key of Amazon Bedrock\n"
        "is taken from the `AWS_BEARER_TOKEN_BEDROCK` environment variable. The client keeps none of them.\n"
        "\n",
        out);

    const String default_region = AIClientFactory::getDefaultAWSRegion();
    const auto typed_region = readLine(
        default_region.empty()
            ? String("AWS Region, such as us-east-1: ")
            : fmt::format("AWS Region [{}]: ", toLineOfMenu(default_region)));
    if (!typed_region)
        return {};

    const String region = typed_region->empty() ? default_region : *typed_region;
    if (region.empty())
    {
        writeString("No Region was entered.\n", out);
        return {};
    }

    AIConfiguration provider;
    provider.provider = "bedrock";
    provider.aws_region = region;

    /// Throws if the Region cannot be one.
    auto client = AIClientFactory::createClient(provider).client.value();

    /// Which models there are depends on the account and on the Region, and a current model is
    /// asked through an inference profile, by the ID of the profile: the user chooses among what
    /// Bedrock lists, instead of the first question failing with a model that is not there.
    const auto listed = client.list_models();

    ModelList models;
    if (listed.is_success())
    {
        for (const auto & name : listed.models)
        {
            if (AIClientTransport::isPresentableModelName(name) && std::ranges::find(models, name) == models.end())
                models.push_back(name);
        }
    }

    if (!models.empty())
    {
        writeString(fmt::format("\nThe models of Amazon Bedrock in {} (the agent needs one that can call tools):\n\n", region), out);

        const auto chosen = chooseAmongModels(models, /*current=*/ {}, /*suggested=*/ client.default_model());
        if (!chosen)
            return {};
        provider.model = models[*chosen];
        return provider;
    }

    /// The credentials may be allowed to ask a model and not to list the models, so the list is
    /// not required: its absence is explained, and the model is asked for by its ID.
    writeString(
        fmt::format(
            "\nAmazon Bedrock did not list its models in {}: {}\n",
            region,
            listed.is_success()
                ? String("the list is empty")
                : AIAgentDisplay::sanitizeForTerminal(AIClientTransport::withoutStackTrace(listed.error_message()))),
        out);

    const auto typed_model = readLine(
        fmt::format("The ID of a model or of an inference profile, such as {} (nothing to go back): ", client.default_model()));
    if (!typed_model || typed_model->empty())
        return {};

    if (!AIClientTransport::isPresentableModelName(*typed_model))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "This cannot be the ID of a model");

    provider.model = *typed_model;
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
        case Option::Kind::GoogleKey:
            question = fmt::format(
                "Save the key{} for future sessions in {}? Only you can read the file. [Y/n] ",
                option.base_url.empty() ? "" : " and the address",
                path.string());
            break;
        case Option::Kind::Bedrock:
            question = fmt::format(
                "Remember this for future sessions in {}? The Region and the model are saved, never a credential. [Y/n] ", path.string());
            break;
    }

    writeChar('\n', out);
    return ask(question, in, out, /*default_yes=*/ true);
}

}
