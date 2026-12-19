#include <base/clickhouseGetEnv.h>
#include <base/pathToString.h>
#include <KeeperClient.h>
#include <Client/LineReader.h>
#include <Client/ClientBase.h>
#include <Client/ClientBaseHelpers.h>
#include <Client/MessageWriteBuffer.h>
#include <Common/VersionNumber.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/Config/getConfigPath.h>
#include <Client/ClientApplicationBase.h>
#include <Common/DNSResolver.h>
#include <Common/EventNotifier.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/getUserHomePath.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/clearPasswordFromCommandLine.h>
#include <IO/LinesFromFileDescriptor.h>
#include <IO/Operators.h>
#include <Poco/Util/HelpFormatter.h>

#if USE_SSL
#include <Poco/Net/Context.h>
#include <Poco/Net/SSLManager.h>
#include <Poco/Net/AcceptCertificateHandler.h>
#include <Poco/Net/RejectCertificateHandler.h>
#include <Poco/Net/SecureStreamSocket.h>
#endif

namespace
{

/// Must match `KeeperClientBase::completeQueryPrefix` word breaks.
char WORD_BREAK_CHARACTERS[] = " \t\v\f\a\b\r\n";

}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

String KeeperClient::executeFourLetterCommand(const String & command)
{
    /// We need to create a new socket every time because ZooKeeper forcefully shuts down the connection after a four-letter-word command.
    constexpr std::string_view secure_scheme = "secure://";
    std::string_view host_and_port = zk_args.hosts[0];
    const bool secure = host_and_port.starts_with(secure_scheme);
    if (secure)
        host_and_port.remove_prefix(secure_scheme.size());
    const auto [host, port] = DNSResolver::splitHostAndPort(String(host_and_port));

    Poco::Net::StreamSocket socket;
    if (secure)
    {
#if USE_SSL
        Poco::Net::SecureStreamSocket secure_socket;
        /// The certificate names the host, while the socket connects to the address it resolves to.
        secure_socket.setPeerHostName(host);
        socket = secure_socket;
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Cannot use a secure connection, because clickhouse-keeper-client was built without SSL support");
#endif
    }

    try
    {
        socket.connect(DNSResolver::instance().resolveAddress(host, port), zk_args.connection_timeout_ms * 1000);
    }
    catch (...)
    {
        /// Remove this possibly stale entry from the DNS cache. There is no `DNSCacheUpdater` in a
        /// client program, so nothing else would ever refresh it, and every later command of the
        /// session would keep trying an address the host has moved away from.
        DNSResolver::instance().removeHostFromCache(host);
        throw;
    }

    socket.setReceiveTimeout(zk_args.operation_timeout_ms * 1000);
    socket.setSendTimeout(zk_args.operation_timeout_ms * 1000);
    socket.setNoDelay(true);

    ReadBufferFromPocoSocket in(socket);
    WriteBufferFromPocoSocket out(socket);

    out.write(command.data(), command.size());
    out.next();
    out.finalize();

    String result;
    readStringUntilEOF(result, in);
    in.next();
    return result;
}


/// `prefix` is the full input line up to the cursor position, as provided by the line editor.
/// For example, if the user typed "ls /foo/b" and pressed Tab, prefix = "ls /foo/b".
std::vector<String> KeeperClient::getCompletions(const String & prefix) const
{
    return completeQueryPrefix(prefix).completions;
}


void KeeperClient::defineOptions(Poco::Util::OptionSet & options)
{
    Poco::Util::Application::defineOptions(options);

    options.addOption(
        Poco::Util::Option("help", "", "show help and exit")
            .binding("help"));

    options.addOption(
        Poco::Util::Option("host", "h", "server hostname. default `localhost`")
            .argument("<host>")
            .binding("host"));

    options.addOption(
        Poco::Util::Option("port", "p", "server port. default `9181`")
            .argument("<port>")
            .binding("port"));

    options.addOption(
        Poco::Util::Option("password", "", "password to connect to keeper server")
            .argument("<password>")
            .binding("password"));

    options.addOption(
        Poco::Util::Option("query", "q", "will execute given query in non-interactive mode, then exit.")
            .argument("<query>")
            .binding("query"));

    options.addOption(
        Poco::Util::Option("connection-timeout", "", "set connection timeout in seconds. default 10s.")
            .argument("<seconds>")
            .binding("connection-timeout"));

    options.addOption(
        Poco::Util::Option("session-timeout", "", "set session timeout in seconds. default 10s.")
            .argument("<seconds>")
            .binding("session-timeout"));

    options.addOption(
        Poco::Util::Option("operation-timeout", "", "set operation timeout in seconds. default 10s.")
            .argument("<seconds>")
            .binding("operation-timeout"));

    options.addOption(
        Poco::Util::Option("use-xid-64", "", "use 64-bit XID. default false.")
            .binding("use-xid-64"));

    options.addOption(
        Poco::Util::Option("config-file", "c", "if set, will try to get a connection string from clickhouse config. by default, `config.xml`, `config.yaml` or `config.yml` in the current directory")
            .argument("<file>")
            .binding("config-file"));

    options.addOption(
        Poco::Util::Option("history-file", "", "set path of history file. default `~/.keeper-client-history`")
            .argument("<file>")
            .binding("history-file"));

    options.addOption(
        Poco::Util::Option("log-level", "", "set log level")
            .argument("<level>")
            .binding("log-level"));

    options.addOption(
        Poco::Util::Option("no-confirmation", "", "if set, will not require a confirmation on several commands. default false for interactive and true for query")
            .binding("no-confirmation"));

    options.addOption(
        Poco::Util::Option("tests-mode", "", "run keeper-client in a special mode for tests. all commands output are separated by special symbols. default false")
            .binding("tests-mode"));

    options.addOption(
        Poco::Util::Option("identity", "", "connect to Keeper using authentication with specified identity. default no identity")
            .argument("<identity>")
            .binding("identity"));

    options.addOption(
        Poco::Util::Option("secure", "s", "use secure connection (adds secure:// prefix to host). default false")
            .binding("secure"));

    options.addOption(
        Poco::Util::Option("tls-cert-file", "", "path to TLS certificate file for secure connection")
            .argument("<file>")
            .binding("tls-cert-file"));

    options.addOption(
        Poco::Util::Option("tls-key-file", "", "path to TLS private key file for secure connection")
            .argument("<file>")
            .binding("tls-key-file"));

    options.addOption(
        Poco::Util::Option("tls-ca-file", "", "path to TLS CA certificate file for secure connection")
            .argument("<file>")
            .binding("tls-ca-file"));

    options.addOption(
        Poco::Util::Option("accept-invalid-certificate", "", "accept invalid TLS certificates (bypasses verification). default false")
            .binding("accept-invalid-certificate"));
}

void KeeperClient::initialize(Poco::Util::Application & /* self */)
{
    suggest.setCompletionsCallback(
        [&](const String & prefix, size_t /* prefix_length */) { return getCompletions(prefix); });

    const String home_path = getUserHomePath();

    if (config().has("history-file"))
        history_file = config().getString("history-file");
    else
        history_file = home_path + "/.keeper-client-history";

    history_max_entries = config().getUInt("history-max-entries", 1000000);

    EventNotifier::init();

    const char * env_password = clickhouseGetEnv("CLICKHOUSE_KEEPER_PASSWORD");
    if (env_password && !config().has("password"))
        config().setString("password", env_password);

    const char * env_identity = clickhouseGetEnv("CLICKHOUSE_KEEPER_IDENTITY");
    if (env_identity && !config().has("identity"))
        config().setString("identity", env_identity);
}

bool KeeperClient::processQueryText(const String & text, bool is_interactive)
{
    if (isExitString(text))
        return false;

    static constexpr size_t total_retries = 10;
    std::chrono::milliseconds current_sleep{100};
    size_t i = 0;

    auto component_guard = Coordination::setCurrentComponent("KeeperClient::processQueryText");
    while (true)
    {
        try
        {
            if (i > 0)
                connectToKeeper();

            executeQueryText(text);
            break;
        }
        catch (Coordination::Exception & err)
        {
            cerr << err.message() << "\n" << flush;

            if (!is_interactive || !Coordination::isHardwareError(err.code))
                break;

            if (i == total_retries)
            {
                cerr << "Failed to connect to Keeper\n" << flush;
                break;
            }

            ++i;
            current_sleep = std::min<std::chrono::milliseconds>(current_sleep * 2, std::chrono::milliseconds{5000});
            cerr << fmt::format("Will try to reconnect after {}ms ({}/{})\n", current_sleep.count(), i, total_retries) << flush;
            std::this_thread::sleep_for(current_sleep);
        }
    }
    return true;
}

void KeeperClient::runInteractiveLineReader()
{

    LineReader::Patterns query_extenders = {"\\"};
    LineReader::Patterns query_delimiters = {};

    auto reader_options = LineReader::Options
    {
        .suggest = suggest,
        .history_file_path = history_file,
        .history_max_entries = history_max_entries,
        .multiline = false,
        .ignore_shell_suspend = false,
        .extenders = query_extenders,
        .delimiters = query_delimiters,
        .word_break_characters = WORD_BREAK_CHARACTERS,
        .highlighter = {},
    };
    LineReader lr(std::move(reader_options));
    lr.enableBracketedPaste();

    while (true)
    {
        String prompt;
        if (waiting_confirmation)
            prompt = "[y/n] ";
        else
            prompt = cwd + " :) ";

        auto input = lr.readLine(prompt, ":-] ");
        if (input.empty())
            break;

        if (!processQueryText(input, /*is_interactive=*/true))
            break;
    }

    cout << "\n" << flush;
}

/// In tests-mode, commands are read line by line from stdin.
/// After each command, a separator (four BEL characters + newline) is written
/// to stdout so the test harness can detect where one command's output ends.
/// Errors from failed commands go to stderr.
/// Every message is flushed as soon as it is written, so the error is in stderr before the separator
/// is written to stdout: otherwise the test harness could see the separator first and miss the error.
void KeeperClient::runInteractiveInputStream()
{
    LinesFromFileDescriptor lines(STDIN_FILENO);
    for (String input; lines.readLine(input);)
    {
        if (!processQueryText(input, /*is_interactive=*/true))
            break;

        cout << "\a\a\a\a\n" << flush;
    }
}

void KeeperClient::runInteractive()
{
    if (config().hasOption("tests-mode"))
        runInteractiveInputStream();
    else
        runInteractiveLineReader();
}

void KeeperClient::connectToKeeper()
{
#if USE_SSL
    /// Configure SSL context if TLS options are provided
    if (config().has("tls-cert-file") || config().has("tls-key-file") || config().has("tls-ca-file") || config().has("accept-invalid-certificate"))
    {
        Poco::Net::Context::VerificationMode verification_mode = Poco::Net::Context::VERIFY_RELAXED;

        if (config().has("accept-invalid-certificate"))
        {
            verification_mode = Poco::Net::Context::VERIFY_NONE;
        }

        auto context = Poco::Net::Context::Ptr(new Poco::Net::Context(
            Poco::Net::Context::TLSV1_2_CLIENT_USE,
            config().getString("tls-key-file", ""),
            config().getString("tls-cert-file", ""),
            config().getString("tls-ca-file", ""),
            verification_mode,
            9,
            true,
            "ALL:!ADH:!LOW:!EXP:!MD5:@STRENGTH"
        ));

        Poco::Net::SSLManager::InvalidCertificateHandlerPtr certificate_handler;
        if (config().has("accept-invalid-certificate"))
        {
            certificate_handler = new Poco::Net::AcceptCertificateHandler(false);
        }
        else
        {
            certificate_handler = new Poco::Net::RejectCertificateHandler(false);
        }

        Poco::Net::SSLManager::instance().initializeClient(nullptr, certificate_handler, context);
    }
#endif

    /// A configuration file can be written in XML or in YAML, so the default one is looked up with
    /// every supported extension, not only with `.xml`.
    const String config_path
        = config().has("config-file") ? config().getString("config-file") : getConfigPathForAnySupportedFormat("config.xml");

    ConfigProcessor config_processor(config_path);

    /// This will handle a situation when clickhouse is running on the embedded config, but config.d folder is also present.
    ConfigProcessor::registerEmbeddedConfig("config.xml", "<clickhouse/>");
    auto clickhouse_config = config_processor.loadConfig();

    Poco::Util::AbstractConfiguration::Keys keys;
    clickhouse_config.configuration->keys("zookeeper", keys);

    zkutil::ZooKeeperArgs new_zk_args;

    if (!config().has("host") && !config().has("port"))
    {
        for (const auto & key : keys)
        {
            if (!key.starts_with("node"))
                continue;

            String prefix = "zookeeper." + key;
            String host = clickhouse_config.configuration->getString(prefix + ".host");
            String port = clickhouse_config.configuration->getString(prefix + ".port", "2181");

            if (clickhouse_config.configuration->getBool(prefix + ".secure", false) || config().has("secure"))
                host = "secure://" + host;

            new_zk_args.hosts.push_back(host + ":" + port);
        }

        if (!new_zk_args.hosts.empty())
            LOG_INFO(getLogger("KeeperClient"), "Found keeper node in {}, will use it for connection", config_path);
    }

    if (new_zk_args.hosts.empty())
    {
        String host = config().getString("host", "localhost");
        String port = config().getString("port", "9181");

        if (config().has("secure"))
            host = "secure://" + host;

        new_zk_args.hosts.push_back(host + ":" + port);
    }

    new_zk_args.availability_zones.resize(new_zk_args.hosts.size());
    new_zk_args.connection_timeout_ms = config().getInt("connection-timeout", 10) * 1000;
    new_zk_args.session_timeout_ms = config().getInt("session-timeout", 10) * 1000;
    new_zk_args.operation_timeout_ms = config().getInt("operation-timeout", 10) * 1000;
    new_zk_args.use_xid_64 = config().hasOption("use-xid-64");
    new_zk_args.password = config().has("password")
        ? config().getString("password")
        : clickhouse_config.configuration->getString("zookeeper.password", "");

    new_zk_args.identity = config().has("identity")
        ? config().getString("identity")
        : clickhouse_config.configuration->getString("zookeeper.identity", "");

    if (!new_zk_args.identity.empty())
        new_zk_args.auth_scheme = "digest";

    zk_args = new_zk_args;
    auto component_guard = Coordination::setCurrentComponent("KeeperClient::connectToKeeper");
    zookeeper = zkutil::ZooKeeper::createWithoutKillingPreviousSessions(std::move(new_zk_args));
}

int KeeperClient::main(const std::vector<String> & args)
{
    /// As in `clickhouse-local`, a positional argument is the query: clickhouse keeper-client "ls /"
    if (!args.empty())
    {
        if (args.size() > 1 || config().has("query"))
        {
            /// Not an exception: Poco catches the exceptions from `main` and returns `EXIT_SOFTWARE`.
            cerr << "Positional option `" << args.back() << "` is not supported.\n" << flush;
            return ErrorCodes::BAD_ARGUMENTS;
        }
        config().setString("query", args[0]);
    }

    String default_log_level;
    if (config().has("query"))
        /// We don't want to see any information log in query mode, unless it was set explicitly
        default_log_level = "error";
    else
        default_log_level = "information";

    Poco::Logger::root().setLevel(config().getString("log-level", default_log_level));

    if (config().hasOption("help"))
    {
        Poco::Util::HelpFormatter help_formatter(KeeperClient::options());
        std::string app_name = (commandName() == "clickhouse-keeper-client") ? "clickhouse-keeper-client" : "clickhouse keeper-client";
        help_formatter.setCommand(app_name);
        help_formatter.setUsage("[OPTION] [query]");
        help_formatter.setHeader("Without a query, the client starts in the interactive mode.");
        cout << printToString([&](std::ostream & stream) { help_formatter.format(stream); }) << flush;
        return 0;
    }

    connectToKeeper();

    if (config().has("no-confirmation") || config().has("query"))
        ask_confirmation = false;

    if (config().has("query"))
    {
        processQueryText(config().getString("query"), /*is_interactive=*/false);
    }
    else
        runInteractive();

    /// Suppress "Finalizing session {}" message.
    getLogger("ZooKeeperClient")->setLevel("error");
    zookeeper.reset();

    return 0;
}

}


int mainEntryClickHouseKeeperClient(int argc, char ** argv);
int mainEntryClickHouseKeeperClient(int argc, char ** argv)
{
    /// They outlive the client, and the messages about the exceptions that it throws are written here.
    DB::MessageWriteBuffer out(STDOUT_FILENO);
    DB::MessageWriteBuffer err(STDERR_FILENO);

    try
    {
        DB::KeeperClient client(out, err);
        client.init(argc, argv);
        clearPasswordFromCommandLine(argc, argv);
        return client.run();
    }
    catch (DB::Exception & e)
    {
        err << DB::getExceptionMessageForLogging(e, false) << "\n" << DB::flush;
        auto code = DB::getCurrentExceptionCode();
        return static_cast<UInt8>(code) ? code : 1;
    }
    catch (const boost::program_options::error & e)
    {
        err << "Bad arguments: " << e.what() << "\n" << DB::flush;
        return DB::ErrorCodes::BAD_ARGUMENTS;
    }
    catch (...)
    {
        err << DB::getCurrentExceptionMessage(true) << "\n" << DB::flush;
        auto code = DB::getCurrentExceptionCode();
        return static_cast<UInt8>(code) ? code : 1;
    }
}
