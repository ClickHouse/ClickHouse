#include <Client/AI/AIClientFactory.h>
#include <base/clickhouseGetEnv.h>

#if defined(AI_SDK_HAS_BEDROCK)
#    include <Common/HTTPConnectionPool.h>
#    include <Common/RemoteHostFilter.h>
#    include <IO/S3/Client.h>
#    include <IO/S3/Credentials.h>
#    include <aws/core/auth/AWSCredentialsProvider.h>
#    include <aws/core/config/ConfigAndCredentialsCacheManager.h>
#    include <aws/core/config/EndpointResolver.h>
#endif

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/ShellCommand.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>

#include <ai/logger.h>

#include <algorithm>
#include <csignal>
#include <cstdlib>
#include <limits>
#include <memory>
#include <mutex>

#include <poll.h>
#include <strings.h>
#include <unistd.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_POLL;
extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
extern const int CHILD_WAS_NOT_EXITED_NORMALLY;
extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// Read a variable from the environment, treating an empty value as unset: a stale
/// `export OPENAI_API_KEY=""` in a shell profile must not hijack the provider selection
/// from a real `ANTHROPIC_API_KEY` (and vice versa), and an empty key can never
/// authenticate anyway.
const char * getFromEnvironment(const char * name)
{
    const char * value = clickhouseGetEnv(name);
    return (value != nullptr && *value != '\0') ? value : nullptr;
}

/// The base URL that the official SDK of the provider would take from the environment. It is
/// used only together with a credential from the environment: a key that is written in the
/// configuration is sent where the configuration says.
std::string getBaseURLFromEnvironment(const char * name)
{
    const char * value = getFromEnvironment(name);
    return value ? AIClientFactory::normalizeBaseURL(value) : "";
}

/// The API key of Amazon Bedrock. The provider of the AI SDK reads the variable itself, and
/// sends the key instead of signing the requests.
constexpr auto BEDROCK_API_KEY_VARIABLE = "AWS_BEARER_TOKEN_BEDROCK";

/// The environment variables that hold the credential of a provider, in the order in which a
/// provider is looked for there when none is chosen.
struct EnvironmentCredential
{
    const char * variable;
    std::string_view provider;
};

constexpr EnvironmentCredential ENVIRONMENT_CREDENTIALS[] = {
    {"OPENAI_API_KEY", "openai"},
    /// An API key takes precedence over a bearer token, as in the SDKs of Anthropic.
    {"ANTHROPIC_API_KEY", "anthropic"},
    {"ANTHROPIC_AUTH_TOKEN", "anthropic"},
    /// `GOOGLE_API_KEY` takes precedence over `GEMINI_API_KEY`, as in the SDKs of Google.
    {"GOOGLE_API_KEY", "google"},
    {"GEMINI_API_KEY", "google"},
    /// The API key of Amazon Bedrock. The other credentials of AWS do not select a provider: they
    /// are there for every service of AWS, and Bedrock is used with them only when it is chosen.
    {BEDROCK_API_KEY_VARIABLE, "bedrock"},
};

/// The credentials of the providers other than `provider` that the environment has as well: for
/// each of those providers, the variable that would be used.
VectorWithMemoryTracking<std::string> getEnvironmentKeysOfOtherProviders(std::string_view provider)
{
    VectorWithMemoryTracking<std::string> keys;
    std::string_view previous_provider;
    for (const auto & credential : ENVIRONMENT_CREDENTIALS)
    {
        if (credential.provider == provider || credential.provider == previous_provider || !getFromEnvironment(credential.variable))
            continue;

        keys.emplace_back(credential.variable);
        previous_provider = credential.provider;
    }
    return keys;
}

/// The variable that the key of the `google` provider is taken from, when the environment has it.
const char * getGoogleKeyVariable()
{
    for (const char * variable : {"GOOGLE_API_KEY", "GEMINI_API_KEY"})
    {
        if (getFromEnvironment(variable))
            return variable;
    }
    return nullptr;
}

constexpr auto OPENAI_BASE_URL = "https://api.openai.com";

/// The part of the path with the version of the Gemini API, which the SDK appends to the base URL.
constexpr std::string_view GOOGLE_API_VERSION_PATH = "/v1beta";

constexpr auto API_RESPONSES = "responses";
constexpr auto API_CHAT_COMPLETIONS = "chat_completions";

ai::Client createOpenAIClient(const AIConfiguration & config, const std::string & api_key, const std::string & base_url)
{
    if (AIClientFactory::usesResponsesAPI(config, base_url))
        return ai::openai::create_responses_client(api_key, base_url);
    return ai::openai::create_client(api_key, base_url);
}

#if defined(AI_SDK_HAS_BEDROCK)
/// The name the AWS SDK gives to the endpoints of Bedrock: the one of its runtime too.
constexpr auto BEDROCK_SERVICE_NAME = "bedrock";

/// Finds the credentials of AWS that sign the requests to Amazon Bedrock, the way ClickHouse finds
/// them for the other services of AWS: with its own chain of providers, which ask what they ask
/// over the HTTP client of ClickHouse.
///
/// The chain of the AWS SDK is not used. It exchanges a web identity token, and assumes the role
/// of a profile, through the HTTP client of the AWS Common Runtime, which ClickHouse builds without
/// TLS, so these would never work here, and that HTTP client would be linked for nothing.
class AWSCredentialsOfMachine
{
public:
    explicit AWSCredentialsOfMachine(std::string region_) : region(std::move(region_)) {}

    /// Whether there is a key to sign a request with.
    bool has()
    {
        const auto credentials = get();
        return !credentials.GetAWSAccessKeyId().empty() && !credentials.GetAWSSecretKey().empty();
    }

    Aws::Auth::AWSCredentials get()
    {
        std::shared_ptr<Aws::Auth::AWSCredentialsProvider> current_chain;
        {
            /// The providers are made when the credentials are first asked for: with an API key
            /// of Amazon Bedrock they never are.
            std::lock_guard lock(mutex);
            if (!chain)
                chain = makeChain();
            current_chain = chain;
        }
        /// The chain remembers the provider that has answered, and that one renews what expires.
        return current_chain->GetAWSCredentials();
    }

private:
    [[nodiscard]] std::shared_ptr<Aws::Auth::AWSCredentialsProvider> makeChain() const
    {
        /// The configuration of the HTTP client keeps a reference to the filter. The client asks
        /// AWS on behalf of its user, on the machine of the user: no host is refused.
        static const RemoteHostFilter remote_host_filter;

        auto client_configuration = S3::ClientFactory::instance().createClientConfiguration(
            region,
            remote_host_filter,
            /*s3_max_redirects=*/ 0,
            /*retry_strategy=*/ {},
            /*s3_slow_all_threads_after_network_error=*/ false,
            /*s3_slow_all_threads_after_retryable_error=*/ false,
            /*enable_s3_requests_logging=*/ false,
            HTTPConnectionGroupType::HTTP,
            /*opt_disk_name=*/ {},
            /*request_throttler=*/ {});

        S3::CredentialsConfiguration credentials_configuration;
        credentials_configuration.use_environment_credentials = true;
        /// The restriction is for a server, which does not lend its own identity to the queries
        /// of its users. Here the identity is the one of the user who runs the client, and who
        /// has chosen Amazon Bedrock.
        credentials_configuration.forbid_implicit_credentials = false;
        /// Where a web identity token is exchanged for credentials, unless the environment or
        /// the profile names a Region for that.
        credentials_configuration.s3_client_region = region;

        return std::make_shared<S3::S3CredentialsProviderChain>(client_configuration, Aws::Auth::AWSCredentials{}, credentials_configuration);
    }

    const std::string region;
    std::mutex mutex;
    std::shared_ptr<Aws::Auth::AWSCredentialsProvider> chain;
};

/// The client of Amazon Bedrock for `config`. Fills in where the requests go.
ai::Client createBedrockClient(const AIConfiguration & config, AIClientResult & result)
{
    std::string region = config.aws_region.empty() ? AIClientFactory::getDefaultAWSRegion() : config.aws_region;
    if (region.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The AWS Region of Amazon Bedrock is not known: {}set the `AWS_REGION` environment variable, "
            "or type `? login` and choose Amazon Bedrock",
            config.provider.empty() ? "" : "set `ai.aws_region` in the client configuration, ");

    if (!AIClientFactory::isValidAWSRegion(region))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "`{}` cannot be an AWS Region: the name of a Region, such as `us-east-1`, has lowercase letters, digits and hyphens", region);

    /// ClickHouse sets the AWS SDK up in its own way - with its HTTP client, its memory tracking
    /// and its logging - the first time it needs it, and shuts it down when the process exits.
    /// The provider of the AI SDK is told so: a setup of its own would not take effect, and it
    /// would turn the shutdown of ClickHouse into nothing, which leaves the threads of the AWS SDK
    /// running while the static objects that they use are destroyed.
    S3::ClientFactory::instance();

    ai::bedrock::BedrockConfig bedrock_config;
    bedrock_config.aws_sdk_initialized_by_application = true;
    bedrock_config.region = region;

    /// The endpoint of the Bedrock runtime only: the models are listed by the control plane of
    /// Bedrock, which is another service at another address.
    bedrock_config.endpoint_override = config.base_url;
    while (bedrock_config.endpoint_override.ends_with('/'))
        bedrock_config.endpoint_override.pop_back();

    /// The SDK limits the size of a request by a number of characters of its own. The conversation
    /// of the agent is limited by the context window of the model, which the provider enforces.
    bedrock_config.security.max_prompt_length = std::numeric_limits<size_t>::max();
    bedrock_config.security.max_message_length = std::numeric_limits<size_t>::max();

    /// When the configuration does not say where the requests go, the environment or the shared
    /// configuration file of AWS may (`AWS_ENDPOINT_URL_BEDROCK`, `AWS_ENDPOINT_URL`,
    /// `endpoint_url`): the AWS SDK is asked what it has found, the way its clients ask it.
    result.base_url = bedrock_config.endpoint_override;
    if (result.base_url.empty())
        result.base_url = std::string(Aws::Config::EndpointResolver::EndpointSource(BEDROCK_SERVICE_NAME, Aws::Auth::GetConfigProfileName()));

    /// The AWS SDK does not send an API key of Bedrock over a connection without TLS, and all it
    /// says is that it has failed to sign the request. So it is said here, before anything is
    /// asked. A redirect of the endpoint does not get the key anywhere else: the clients of the
    /// provider ask not to follow redirects, and `PocoHTTPClient` then takes a redirect as an error.
    if (getFromEnvironment(BEDROCK_API_KEY_VARIABLE) && strncasecmp(result.base_url.c_str(), "http://", 7) == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The API key of Amazon Bedrock in the `{}` environment variable is not sent over a connection without TLS, "
            "and the endpoint {} is not an `https` one",
            BEDROCK_API_KEY_VARIABLE, result.base_url);

    auto credentials_of_machine = std::make_shared<AWSCredentialsOfMachine>(region);

    /// Without credentials every request would be refused by AWS with a message about a missing
    /// token. It is said here instead, with where the credentials are looked for. With an API key
    /// of Amazon Bedrock the requests are not signed, and nothing is looked for.
    if (!getFromEnvironment(BEDROCK_API_KEY_VARIABLE) && !credentials_of_machine->has())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "No credentials of AWS are found for Amazon Bedrock. They are looked for in the `AWS_ACCESS_KEY_ID` and "
            "`AWS_SECRET_ACCESS_KEY` environment variables, as a sign-in of IAM Identity Center (`aws sso login`), as a web identity "
            "token, as the role of the container or of the instance, and in the shared credentials file of AWS. "
            "An API key of Amazon Bedrock is taken from the `{}` environment variable",
            BEDROCK_API_KEY_VARIABLE);

    result.aws_region = std::move(region);
    return ai::bedrock::create_client(
        bedrock_config,
        [credentials_of_machine]
        {
            const auto credentials = credentials_of_machine->get();
            return ai::bedrock::AwsCredentials{
                .access_key_id = std::string(credentials.GetAWSAccessKeyId()),
                .secret_access_key = std::string(credentials.GetAWSSecretKey()),
                .session_token = std::string(credentials.GetSessionToken())};
        });
}
#endif

/// A credential is short and the diagnostics of a failed command are a few lines.
constexpr size_t MAX_COMMAND_OUTPUT_BYTES = 1 << 16;

/// Read what the command writes to stdout and stderr until both are closed. They are read
/// together: a command that fills the pipe of one while the client waits on the other would
/// never finish. For the same reason everything is read, also what is beyond the limit and is
/// not kept. Returns whether a part of the output (of stdout) was not kept.
bool readOutputOfCommand(const std::string & command, int stdout_fd, int stderr_fd, std::string & output, std::string & errors)
{
    pollfd fds[2] = {{.fd = stdout_fd, .events = POLLIN, .revents = 0}, {.fd = stderr_fd, .events = POLLIN, .revents = 0}};
    std::string * targets[2] = {&output, &errors};
    size_t open_fds = 2;
    bool truncated = false;
    char buffer[4096];

    while (open_fds)
    {
        if (-1 == ::poll(fds, 2, -1))
        {
            if (errno == EINTR)
                continue;
            throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot read the output of the command `{}`", command);
        }

        for (size_t i = 0; i < 2; ++i)
        {
            /// A negative descriptor is one that is finished: `poll` ignores it.
            if (fds[i].fd < 0 || !(fds[i].revents & (POLLIN | POLLHUP | POLLERR)))
                continue;

            const ssize_t bytes_read = ::read(fds[i].fd, buffer, sizeof(buffer));
            if (bytes_read < 0)
            {
                if (errno == EINTR || errno == EAGAIN)
                    continue;
                throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read the output of the command `{}`", command);
            }

            if (bytes_read == 0)
            {
                fds[i].fd = -1;
                --open_fds;
                continue;
            }

            const size_t bytes_to_keep = std::min<size_t>(bytes_read, MAX_COMMAND_OUTPUT_BYTES - targets[i]->size());
            targets[i]->append(buffer, bytes_to_keep);
            /// The diagnostics may be cut short. The output may not: it would be another text.
            truncated |= i == 0 && bytes_to_keep < static_cast<size_t>(bytes_read);
        }
    }

    return truncated;
}

}

std::string AIClientFactory::normalizeBaseURL(std::string base_url, std::string_view version)
{
    while (base_url.ends_with('/'))
        base_url.pop_back();

    if (base_url.ends_with(version))
        base_url.resize(base_url.size() - version.size());

    return base_url;
}

bool AIClientFactory::isOpenAIItself(const std::string & base_url)
{
    return base_url.empty() || base_url == OPENAI_BASE_URL;
}

bool AIClientFactory::usesResponsesAPI(const AIConfiguration & config, const std::string & base_url)
{
    if (!config.api.empty())
        return config.api == API_RESPONSES;

    /// OpenAI serves the tool calling of its current models through the Responses API only, and
    /// the agent is nothing without tools. Another service at the address is asked the way all
    /// of them understand.
    return isOpenAIItself(base_url);
}

bool AIClientFactory::asksNotToStore(const std::string & provider, const std::string & base_url)
{
    return provider == "openai" && isOpenAIItself(base_url);
}

bool AIClientFactory::bindsReasoningToConversation(const std::string & provider)
{
    return provider == "bedrock" || provider == "anthropic";
}

bool AIClientFactory::hasBedrock()
{
#if defined(AI_SDK_HAS_BEDROCK)
    return true;
#else
    return false;
#endif
}

std::string AIClientFactory::getAWSRegionFromEnvironment()
{
    /// The tools of AWS do not agree on which of the two takes precedence, so the client
    /// says which Region it uses.
    for (const char * variable : {"AWS_REGION", "AWS_DEFAULT_REGION"})
    {
        if (const char * region = getFromEnvironment(variable))
            return region;
    }
    return {};
}

std::string AIClientFactory::getDefaultAWSRegion()
{
    std::string region = getAWSRegionFromEnvironment();
#if defined(AI_SDK_HAS_BEDROCK)
    if (region.empty())
    {
        /// The AWS SDK loads the shared configuration file when it is set up.
        S3::ClientFactory::instance();
        region = std::string(Aws::Config::GetCachedConfigValue("region"));
    }
#endif
    return region;
}

bool AIClientFactory::isValidAWSRegion(std::string_view region)
{
    return !region.empty() && std::ranges::all_of(region, [](char c) { return isLowerAlphaASCII(c) || isNumericASCII(c) || c == '-'; });
}

AIClientFactory::CommandResult AIClientFactory::runCommand(const std::string & command)
{
    /// If the command is given up before it ends - reading its output has failed - it is
    /// terminated, instead of being waited for while nothing reads what it writes.
    ShellCommand::Config config(command);
    config.terminate_in_destructor_strategy = ShellCommand::DestructorStrategy(/*terminate_in_destructor_=*/ true, SIGTERM);

    auto process = ShellCommand::execute(config);
    process->in.close();

    CommandResult result;
    result.truncated = readOutputOfCommand(command, process->out.getFD(), process->err.getFD(), result.output, result.errors);
    result.exit_code = process->tryWait();
    return result;
}

std::string AIClientFactory::runCredentialCommand(const std::string & command)
{
    const CommandResult result = runCommand(command);

    if (result.exit_code)
    {
        const auto diagnostics = trimWhitespace(result.errors);
        throw Exception(ErrorCodes::CHILD_WAS_NOT_EXITED_NORMALLY,
            "The command `{}`, which prints the credential of the AI provider, exited with code {}{}{}",
            command, result.exit_code, diagnostics.empty() ? "" : ": ", diagnostics);
    }

    /// A credential is sent in an HTTP header, so it is one line without control characters.
    /// What the command printed is not shown: it is, or contains, a secret.
    const auto credential = trimWhitespace(result.output);
    if (result.truncated || std::ranges::any_of(credential, isControlOrDeleteASCII))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The command `{}`, which prints the credential of the AI provider, printed something else than a single line of text", command);

    if (credential.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The command `{}`, which prints the credential of the AI provider, printed nothing", command);

    return std::string(credential);
}

bool AIClientFactory::hasCredentialInEnvironment()
{
    /// The variables that the environment-based fallbacks of `createClient` look at.
    return std::ranges::any_of(
        ENVIRONMENT_CREDENTIALS,
        [](const EnvironmentCredential & credential) { return getFromEnvironment(credential.variable) != nullptr; });
}

AIClientResult AIClientFactory::createClient(const AIConfiguration & config)
{
    auto logger = getLogger("AIClientFactory");
    AIClientResult result;

    /// The default logger of the SDK prints to stdout, into the terminal of the client, and a
    /// provider may log already when its client is created: the one of Bedrock does.
    ai::logger::install_logger(std::make_shared<ai::logger::NullLogger>());

    // If no provider is specified, try environment-based fallbacks
    if (config.provider.empty())
    {
        LOG_DEBUG(logger, "No AI provider specified, trying environment-based fallbacks");
        if (const char * openai_key = getFromEnvironment("OPENAI_API_KEY"))
        {
#if defined(AI_SDK_HAS_OPENAI)
            result.base_url = getBaseURLFromEnvironment("OPENAI_BASE_URL");
            result.client = createOpenAIClient(config, openai_key, result.base_url);
            result.inferred_from_env = true;
            result.provider = "openai";
            result.environment_variable = "OPENAI_API_KEY";
            result.unused_environment_keys = getEnvironmentKeysOfOtherProviders(result.provider);
            return result;
#else
            LOG_DEBUG(logger, "Ignoring OPENAI_API_KEY because OpenAI support is not compiled in");
#endif
        }

#if defined(AI_SDK_HAS_ANTHROPIC)
        /// An API key takes precedence over a bearer token, as in the SDKs of Anthropic.
        if (const char * anthropic_key = getFromEnvironment("ANTHROPIC_API_KEY"))
        {
            result.base_url = getBaseURLFromEnvironment("ANTHROPIC_BASE_URL");
            result.client = ai::anthropic::create_client(anthropic_key, result.base_url);
            result.inferred_from_env = true;
            result.provider = "anthropic";
            result.environment_variable = "ANTHROPIC_API_KEY";
            result.unused_environment_keys = getEnvironmentKeysOfOtherProviders(result.provider);
            return result;
        }

        if (const char * anthropic_token = getFromEnvironment("ANTHROPIC_AUTH_TOKEN"))
        {
            result.base_url = getBaseURLFromEnvironment("ANTHROPIC_BASE_URL");
            result.client = ai::anthropic::create_client_with_auth_token(anthropic_token, result.base_url);
            result.inferred_from_env = true;
            result.provider = "anthropic";
            result.environment_variable = "ANTHROPIC_AUTH_TOKEN";
            result.unused_environment_keys = getEnvironmentKeysOfOtherProviders(result.provider);
            return result;
        }
#else
        if (getFromEnvironment("ANTHROPIC_API_KEY") || getFromEnvironment("ANTHROPIC_AUTH_TOKEN"))
            LOG_DEBUG(logger, "Ignoring the Anthropic credential of the environment because Anthropic support is not compiled in");
#endif

        if (const char * google_key_variable = getGoogleKeyVariable())
        {
#if defined(AI_SDK_HAS_GOOGLE)
            result.client = ai::google::create_client(getFromEnvironment(google_key_variable));
            result.inferred_from_env = true;
            result.provider = "google";
            result.environment_variable = google_key_variable;
            result.unused_environment_keys = getEnvironmentKeysOfOtherProviders(result.provider);
            return result;
#else
            LOG_DEBUG(logger, "Ignoring {} because Google support is not compiled in", google_key_variable);
#endif
        }

        if (getFromEnvironment(BEDROCK_API_KEY_VARIABLE))
        {
#if defined(AI_SDK_HAS_BEDROCK)
            /// The provider of the AI SDK takes the key from the environment itself. What the
            /// machine does not have to say is the Region, and then the key cannot be used: this
            /// is an error rather than a reason to behave as if there were no key.
            result.client = createBedrockClient(config, result);
            result.inferred_from_env = true;
            result.provider = "bedrock";
            result.environment_variable = BEDROCK_API_KEY_VARIABLE;
            return result;
#else
            LOG_DEBUG(logger, "Ignoring {} because Amazon Bedrock support is not compiled in", BEDROCK_API_KEY_VARIABLE);
#endif
        }

        result.no_configuration_found = true;
        return result;
    }
    else if (config.provider == "openai")
    {
        result.provider = "openai";
        result.base_url = normalizeBaseURL(config.base_url);

        std::string api_key = config.api_key_command.empty() ? config.api_key : runCredentialCommand(config.api_key_command);
        if (api_key.empty())
        {
            /// The key is taken from the environment here: the SDK is third-party code, which
            /// does not see the environment (see `clickhouseGetEnv`). Without a key the SDK throws.
            result.inferred_from_env = true;
            result.environment_variable = "OPENAI_API_KEY";
            if (const char * key = getFromEnvironment("OPENAI_API_KEY"))
                api_key = key;
            if (result.base_url.empty())
                result.base_url = getBaseURLFromEnvironment("OPENAI_BASE_URL");
        }

        result.client = createOpenAIClient(config, api_key, result.base_url);
        return result;
    }
    else if (config.provider == "anthropic")
    {
        result.provider = "anthropic";
        result.base_url = normalizeBaseURL(config.base_url);

        std::string api_key = config.api_key_command.empty() ? config.api_key : runCredentialCommand(config.api_key_command);
        std::string auth_token = config.auth_token_command.empty() ? config.auth_token : runCredentialCommand(config.auth_token_command);

        if (api_key.empty() && auth_token.empty())
        {
            result.inferred_from_env = true;
            result.environment_variable = "ANTHROPIC_API_KEY";
            if (result.base_url.empty())
                result.base_url = getBaseURLFromEnvironment("ANTHROPIC_BASE_URL");

            /// Both are taken from the environment here: the SDK is third-party code, which does
            /// not see the environment (see `clickhouseGetEnv`). The token has the lower precedence,
            /// as in the SDKs of Anthropic. Without both the SDK throws.
            if (const char * key = getFromEnvironment("ANTHROPIC_API_KEY"))
            {
                api_key = key;
            }
            else if (const char * token = getFromEnvironment("ANTHROPIC_AUTH_TOKEN"))
            {
                auth_token = token;
                result.environment_variable = "ANTHROPIC_AUTH_TOKEN";
            }
        }

        if (auth_token.empty())
            result.client = ai::anthropic::create_client(api_key, result.base_url);
        else
            result.client = ai::anthropic::create_client_with_auth_token(auth_token, result.base_url);
        return result;
    }

#if defined(AI_SDK_HAS_GOOGLE)
    else if (config.provider == "google")
    {
        result.provider = "google";
        result.base_url = normalizeBaseURL(config.base_url, GOOGLE_API_VERSION_PATH);

        std::string api_key = config.api_key_command.empty() ? config.api_key : runCredentialCommand(config.api_key_command);
        if (api_key.empty())
        {
            /// The key is taken from the environment here: the SDK is third-party code, which
            /// does not see the environment (see `clickhouseGetEnv`). Without a key the SDK throws.
            result.inferred_from_env = true;
            const char * variable = getGoogleKeyVariable();
            result.environment_variable = variable ? variable : "GOOGLE_API_KEY";
            if (const char * key = variable ? getFromEnvironment(variable) : nullptr)
                api_key = key;
        }

        result.client = ai::google::create_client(api_key, result.base_url);
        return result;
    }
#endif

    else if (config.provider == "bedrock")
    {
#if defined(AI_SDK_HAS_BEDROCK)
        /// The credential is whatever the machine has for AWS, and the provider is the one that
        /// was chosen: nothing is inferred.
        result.provider = "bedrock";
        result.client = createBedrockClient(config, result);
        return result;
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The 'bedrock' AI provider is not available: this build of the client is without the AWS SDK");
#endif
    }

    // Unknown provider
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Unknown AI provider: '{}'. Supported providers are: 'openai', 'anthropic', 'google', 'bedrock'",
        config.provider);
}

AIConfiguration AIClientFactory::loadConfiguration(const Poco::Util::AbstractConfiguration & config)
{
    AIConfiguration ai_config;

    // Load basic settings
    if (config.has("ai.api_key"))
        ai_config.api_key = config.getString("ai.api_key");

    if (config.has("ai.auth_token"))
        ai_config.auth_token = config.getString("ai.auth_token");

    if (config.has("ai.api_key_command"))
        ai_config.api_key_command = config.getString("ai.api_key_command");

    if (config.has("ai.auth_token_command"))
        ai_config.auth_token_command = config.getString("ai.auth_token_command");

    if (config.has("ai.provider"))
        ai_config.provider = config.getString("ai.provider");

    if (config.has("ai.api"))
        ai_config.api = config.getString("ai.api");

    if (config.has("ai.model"))
        ai_config.model = config.getString("ai.model");

    // Load optional settings with defaults
    if (config.has("ai.temperature"))
        ai_config.temperature = config.getDouble("ai.temperature");

    if (config.has("ai.max_tokens"))
    {
        ai_config.max_tokens = config.getUInt64("ai.max_tokens");
        if (ai_config.max_tokens == 0 || ai_config.max_tokens > static_cast<size_t>(std::numeric_limits<int>::max()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `ai.max_tokens` setting must be between 1 and {}", std::numeric_limits<int>::max());
    }

    if (config.has("ai.max_steps"))
        ai_config.max_steps = config.getUInt64("ai.max_steps");

    // Load custom system prompt if provided
    if (config.has("ai.system_prompt"))
        ai_config.system_prompt = config.getString("ai.system_prompt");

    // Load custom base URL: an OpenAI-compatible API, or a gateway in front of the API of the provider
    if (config.has("ai.base_url"))
        ai_config.base_url = config.getString("ai.base_url");

    if (config.has("ai.enable_schema_access"))
        ai_config.enable_schema_access = config.getBool("ai.enable_schema_access");

    if (config.has("ai.aws_region"))
        ai_config.aws_region = config.getString("ai.aws_region");

    // Validate the loaded configuration
    if (!ai_config.provider.empty() && ai_config.provider != "openai" && ai_config.provider != "anthropic" && ai_config.provider != "google"
        && ai_config.provider != "bedrock")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Invalid AI provider: '{}'. Must be 'openai', 'anthropic', 'google' or 'bedrock'", ai_config.provider);

    if (ai_config.provider == "bedrock")
    {
        /// Bedrock is asked with the credentials of AWS, which are found on the machine: a key
        /// written here would be left unused without a word.
        if (!ai_config.api_key.empty() || !ai_config.api_key_command.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The 'bedrock' provider takes no `ai.api_key` or `ai.api_key_command`: it uses the credentials of AWS that are found "
                "in the environment, in the shared configuration files of AWS or as the role of the machine. "
                "An API key of Amazon Bedrock goes to the `AWS_BEARER_TOKEN_BEDROCK` environment variable");

        if (!ai_config.aws_region.empty() && !isValidAWSRegion(ai_config.aws_region))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid `ai.aws_region` setting: '{}'. The name of an AWS Region, such as 'us-east-1', has lowercase letters, digits and hyphens",
                ai_config.aws_region);
    }
    else if (!ai_config.aws_region.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `ai.aws_region` setting is for the 'bedrock' provider, so it requires `ai.provider` to be 'bedrock'");

    /// Without a provider, the base URL would apply to whichever provider the environment
    /// selects, and a command would never be run.
    if (ai_config.provider.empty())
    {
        if (!ai_config.base_url.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `ai.base_url` setting requires the `ai.provider` setting");
        if (ai_config.hasCredentialCommand())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The `ai.api_key_command` and `ai.auth_token_command` settings require the `ai.provider` setting");
    }

    if (!ai_config.api.empty())
    {
        if (ai_config.provider != "openai")
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The `ai.api` setting chooses between the two APIs of the 'openai' provider, so it requires `ai.provider` to be 'openai'");
        if (ai_config.api != API_RESPONSES && ai_config.api != API_CHAT_COMPLETIONS)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Invalid `ai.api` setting: '{}'. Must be '{}' or '{}'", ai_config.api, API_RESPONSES, API_CHAT_COMPLETIONS);
    }

    if ((!ai_config.auth_token.empty() || !ai_config.auth_token_command.empty()) && ai_config.provider != "anthropic")
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The `ai.auth_token` and `ai.auth_token_command` settings are for the 'anthropic' provider. {}",
            ai_config.provider == "openai"
                ? "The API key of the 'openai' provider is sent as a bearer token: use `ai.api_key` or `ai.api_key_command`"
                : (ai_config.provider == "bedrock"
                    ? "An API key of Amazon Bedrock goes to the `AWS_BEARER_TOKEN_BEDROCK` environment variable"
                    : "Use `ai.api_key` or `ai.api_key_command`"));

    const size_t credentials = !ai_config.api_key.empty() + !ai_config.auth_token.empty()
        + !ai_config.api_key_command.empty() + !ai_config.auth_token_command.empty();
    if (credentials > 1)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Only one of the `ai.api_key`, `ai.auth_token`, `ai.api_key_command` and `ai.auth_token_command` settings can be set");

    return ai_config;
}

void AIClientFactory::applyProvider(AIConfiguration & config, const AIConfiguration & provider)
{
    config.provider = provider.provider;
    config.api_key = provider.api_key;
    config.auth_token = provider.auth_token;
    config.api_key_command = provider.api_key_command;
    config.auth_token_command = provider.auth_token_command;
    config.base_url = provider.base_url;
    config.aws_region = provider.aws_region;
    config.api = provider.api;

    /// A model that is named in the client configuration without a provider is meant for
    /// whichever provider is in use, so it stays unless the provider was chosen with a model.
    if (!provider.model.empty())
        config.model = provider.model;
}

}
