#include <Client/ClientApplicationBase.h>

#include <base/argsToConfig.h>
#include <base/safeExit.h>
#include <Common/clearPasswordFromCommandLine.h>
#include <Common/TerminalSize.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/SignalHandlers.h>
#include <Client/JWTProvider.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/MergeTreeSettings.h>

#include <Common/config_version.h>
#include "config.h"

#if defined(OS_WINDOWS)
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <mutex>
#include <Poco/UnWindows.h>
#endif

#include <algorithm>
#include <limits>
#include <unordered_set>
#include <string>
#include <fmt/ranges.h>
#include <boost/algorithm/string/case_conv.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/split.hpp>

using namespace std::literals;

namespace CurrentMetrics
{
    extern const Metric MemoryTracking;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_SET_SIGNAL_HANDLER;
    extern const int SUPPORT_IS_DISABLED;
}

static ClientInfo::QueryKind parseQueryKind(const String & query_kind)
{
    if (query_kind == "initial_query")
        return ClientInfo::QueryKind::INITIAL_QUERY;
    if (query_kind == "secondary_query")
        return ClientInfo::QueryKind::SECONDARY_QUERY;
    if (query_kind == "no_query")
        return ClientInfo::QueryKind::NO_QUERY;
    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unknown query kind {}", query_kind);
}

#if defined(OS_WINDOWS)

/// The console-control counterpart of `interruptSignalHandler` below: Windows reports Ctrl+C to a
/// console program by calling this handler on a thread of its own making rather than by
/// interrupting an existing one. Returning TRUE suppresses the default action, which is to end
/// the process; like the POSIX handler, a repeated Ctrl+C while a stop is already requested exits.
///
/// Because the handler runs on its own thread, it must not look at `Poco::Util::Application`'s
/// instance pointer, which the main thread clears without synchronization while the application
/// is being destroyed. Instead, the application registers itself here when it installs the
/// handler and unregisters in its destructor; the mutex makes the destructor wait for a callback
/// that is already using the application, and later callbacks find no application.
static std::mutex console_control_mutex;
static ClientApplicationBase * console_control_application = nullptr;

static BOOL WINAPI consoleControlHandler(DWORD control_type)
{
    /// Ctrl+Break as well: it is the other way to interrupt a console program, and unlike Ctrl+C
    /// it can never be turned into ordinary input, so leaving it alone would end the process.
    /// (`Poco/UnWindows.h` undefines `TRUE` and `FALSE`, hence the bare 0 and 1.)
    if (control_type != CTRL_C_EVENT && control_type != CTRL_BREAK_EVENT)
        return 0;

    bool stopped = false;
    {
        std::lock_guard lock(console_control_mutex);
        /// The handler might be called before the application has registered itself or after it
        /// has unregistered, so check it.
        if (console_control_application)
            stopped = console_control_application->tryStopQuery();
    }

    /// Outside the lock: exiting does not use the application, and the destructor must not wait
    /// for it.
    if (stopped)
        safeExit(128 + SIGINT);

    return 1;
}

#else

/// This signal handler is set only for SIGINT and SIGQUIT.
void interruptSignalHandler(int signum)
{
    /// Signal handler might be called even before the setup is fully finished
    /// and client application started to process the query.
    /// Because of that we have to manually check it.
    if (auto * instance = ClientApplicationBase::instanceRawPtr(); instance)
        if (auto * base = dynamic_cast<ClientApplicationBase *>(instance); base)
            if (base->tryStopQuery())
                /// No leak check: in signal context it deadlocks if the interrupt landed under
                /// the allocator lock. Quiet, because here stderr is program output, not a log.
                safeExit(128 + signum, LeakCheck::SkipQuietly);
}

#endif

ClientApplicationBase::~ClientApplicationBase()
{
    try
    {
#if defined(OS_WINDOWS)
        {
            /// Waits for a console control callback that is using this application to finish.
            std::lock_guard lock(console_control_mutex);
            if (console_control_application == this)
                console_control_application = nullptr;
        }
        SetConsoleCtrlHandler(consoleControlHandler, 0);
#else
#if defined(OS_HAS_SIGNAL_HANDLERS)
        writeSignalIDtoSignalPipe(SignalListener::StopThread);
        signal_listener_thread.join();
#endif
        HandledSignals::instance().reset();
#endif
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

ClientApplicationBase::ClientApplicationBase() : ClientBase(STDIN_FILENO, STDOUT_FILENO, STDERR_FILENO) {}

ClientApplicationBase & ClientApplicationBase::getInstance()
{
    return dynamic_cast<ClientApplicationBase&>(Poco::Util::Application::instance());
}

bool ClientApplicationBase::isEmbeeddedClient() const
{
    return false;
}

void ClientApplicationBase::setupSignalHandler()
{
#if defined(OS_WINDOWS)
    /// The POSIX branch below installs a `SIGINT` handler so that Ctrl+C cancels the running query
    /// instead of ending the process. Windows reports Ctrl+C through a console control handler,
    /// not a signal.
    {
        std::lock_guard lock(console_control_mutex);
        console_control_application = this;
    }
    if (!SetConsoleCtrlHandler(consoleControlHandler, 1))
        throw Exception(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER,
            "Cannot install the console control handler, error code: {}", GetLastError());
#else

    ClientApplicationBase::getInstance().stopQuery();

    struct sigaction new_act{};
    memset(&new_act, 0, sizeof(new_act));

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    new_act.sa_handler = interruptSignalHandler;
#pragma clang diagnostic pop
    new_act.sa_flags = 0;

#if defined(OS_DARWIN)
    sigemptyset(&new_act.sa_mask);
#else
    if (sigemptyset(&new_act.sa_mask))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler");
#endif

    if (sigaction(SIGINT, &new_act, nullptr))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler");

    if (sigaction(SIGQUIT, &new_act, nullptr))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set signal handler");
#endif
}

void ClientApplicationBase::addMultiquery(std::string_view query, Arguments & common_arguments) const
{
    common_arguments.emplace_back("--multiquery");
    common_arguments.emplace_back("-q");
    common_arguments.emplace_back(query);
}

Poco::Util::LayeredConfiguration & ClientApplicationBase::getClientConfiguration()
{
    return config();
}

void ClientApplicationBase::addOptionsToHints(const OptionsDescription & options_description)
{
    auto getter = [](const auto & op)
    {
        String op_long_name = op->long_name();
        return "--" + String(op_long_name);
    };

    if (options_description.main_description)
    {
        const auto & main_options = options_description.main_description->options();
        std::transform(main_options.begin(), main_options.end(), std::back_inserter(cmd_options), getter);
    }

    if (options_description.external_description)
    {
        const auto & external_options = options_description.external_description->options();
        std::transform(external_options.begin(), external_options.end(), std::back_inserter(cmd_options), getter);
    }

    if (options_description.hosts_and_ports_description)
    {
        const auto & hosts_and_ports_description = options_description.hosts_and_ports_description->options();
        std::transform(hosts_and_ports_description.begin(), hosts_and_ports_description.end(), std::back_inserter(cmd_options), getter);
    }
}

void ClientApplicationBase::init(int argc, char ** argv)
{
    namespace po = boost::program_options;

    /// Don't parse options with Poco library, we prefer neat boost::program_options.
    stopOptionsProcessing();

    std::vector<Arguments> external_tables_arguments;
    Arguments common_arguments = {""}; /// 0th argument is ignored.
    std::vector<Arguments> hosts_and_ports_arguments;

    if (argc)
        argv0 = argv[0];

    /// Set application name for help messages based on how the binary was invoked
    std::string_view argv0_view(argv0 ? argv0 : "");
    std::string name_with_dash = "clickhouse-" + getName();
    if (argv0_view.contains(name_with_dash))
        app_name = name_with_dash;
    else
        app_name = "clickhouse " + getName();

    readArguments(argc, argv, common_arguments, external_tables_arguments, hosts_and_ports_arguments);

    /// Support for Unicode dashes
    /// Interpret Unicode dashes as default double-hyphen
    for (auto & arg : common_arguments)
    {
        // replace em-dash(U+2014)
        boost::replace_all(arg, "—", "--");
        // replace en-dash(U+2013)
        boost::replace_all(arg, "–", "--");
        // replace mathematical minus(U+2212)
        boost::replace_all(arg, "−", "--");
    }

    OptionsDescription options_description;
    addCommonOptions(options_description);
    addExtraOptions(options_description);
    /// Copy them to be able to print a simplified version of the help message.
    OptionsDescription options_description_non_verbose = options_description;
    addSettingsToProgramOptionsAndSubscribeToChanges(options_description);
    addOptionsToHints(options_description);

    po::variables_map options;
    parseAndCheckOptions(options_description, options, common_arguments);
    po::notify(options);

    if (options.contains("version") || options.contains("V"))
    {
        showClientVersion();
        exit(0); // NOLINT(concurrency-mt-unsafe)
    }

    if (options.contains("version-clean"))
    {
        output_stream << VERSION_STRING << flush;
        exit(0); // NOLINT(concurrency-mt-unsafe)
    }

    /// If user writes -help instead of --help.
    bool user_made_a_typo = options.contains("host") && options["host"].as<std::string>() == "elp";
    if (options.contains("help") || user_made_a_typo)
    {
        if (options.contains("verbose"))
            printHelpMessage(options_description);
        else
            printHelpMessage(options_description_non_verbose);
        exit(0); // NOLINT(concurrency-mt-unsafe)
    }

    /// Obsolete settings have no effect (or must be defined in the server configuration instead).
    /// Refuse them on the command line, so that they are removed from scripts instead of being silently ignored.
    /// With `--allow_merge_tree_settings`, `MergeTree` settings can be specified on the command line as well.
    std::vector<String> obsolete_settings;
    for (const auto & name : cmd_settings->getChangedAndObsoleteNames())
        obsolete_settings.emplace_back(name);
    for (const auto & change : cmd_merge_tree_settings->changes())
        if (MergeTreeSettings::tryGetTierOfBuiltin(change.name) == SettingsTierType::OBSOLETE)
            obsolete_settings.emplace_back(change.name);

    if (!obsolete_settings.empty())
    {
        bool single_element = obsolete_settings.size() == 1;
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Obsolete setting{} ['{}'] {} specified on the command line. Obsolete settings have no effect or must be defined "
            "in the server configuration instead, and they will be removed. Please remove {} from the command line. "
            "See 'SELECT name, description FROM system.settings WHERE is_obsolete'",
            single_element ? "" : "s", fmt::join(obsolete_settings, "', '"), single_element ? "is" : "are", single_element ? "it" : "them");
    }

    addOptionsToTheClientConfiguration(options);

    query_processing_stage = QueryProcessingStage::fromString(options["stage"].as<std::string>());
    query_kind = parseQueryKind(options["query_kind"].as<std::string>());
    profile_events.print = options.contains("print-profile-events");

    processOptions(options_description, options, external_tables_arguments, hosts_and_ports_arguments);

    {
        std::unordered_set<std::string> alias_names;
        alias_names.reserve(options_description.main_description->options().size());
        for (const auto& option : options_description.main_description->options())
            alias_names.insert(option->long_name());
        argsToConfig(common_arguments, getClientConfiguration(), 100, &alias_names);
    }

    clearPasswordFromCommandLine(argc, argv);

    /// Limit on total memory usage
    std::string max_client_memory_usage = getClientConfiguration().getString("max_memory_usage_in_client", "0" /*default value*/);
    if (max_client_memory_usage != "0")
    {
        UInt64 max_client_memory_usage_int = parseWithSizeSuffix<UInt64>(max_client_memory_usage.c_str(), max_client_memory_usage.length());

        total_memory_tracker.setHardLimit(static_cast<Int64>(
            std::min<UInt64>(max_client_memory_usage_int, std::numeric_limits<Int64>::max())));
        total_memory_tracker.setDescription("Global");
        total_memory_tracker.setMetric(CurrentMetrics::MemoryTracking);
    }

#if !defined(OS_WINDOWS)
    /// Print stacktrace in case of crash
    HandledSignals::instance().setupTerminateHandler();
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    /// We don't setup signal handlers for SIGINT, SIGQUIT, SIGTERM because we don't
    /// have an option for client to shutdown gracefully.
#else
    /// `HandledSignals` is built on `sigaction` and its signal pipe, which Windows does not have.
    /// Report an uncaught exception directly to stderr instead, with the stack trace captured at
    /// the throw. Faults such as access violations come through Structured Exception Handling
    /// and are not covered here.
    std::set_terminate([]
    {
        static thread_local bool terminating = false;
        if (terminating)
            std::abort();
        terminating = true;

        std::string message;
        if (std::current_exception())
            message = "Terminate called for uncaught exception:\n" + getCurrentExceptionMessage(true) + "\n";
        else
            message = "Terminate called without an active exception\n";
        std::fwrite(message.data(), 1, message.size(), stderr);
        std::fflush(stderr);
        std::abort();
    });
#endif

    fatal_channel_ptr = new Poco::SplitterChannel;
    fatal_console_channel_ptr = new Poco::ConsoleChannel;
    fatal_channel_ptr->addChannel(fatal_console_channel_ptr);

    if (options.contains("client_logs_file"))
    {
        if (isEmbeeddedClient())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Writing logs to a file is disabled in an embedded mode.");

        fatal_file_channel_ptr = new Poco::SimpleFileChannel(options["client_logs_file"].as<std::string>());
        fatal_channel_ptr->addChannel(fatal_file_channel_ptr);
    }

    fatal_log = createLogger(fatal_log_name, fatal_channel_ptr.get(), Poco::Message::PRIO_FATAL);
#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// Without signals nothing ever writes to the signal pipe, so there is nothing to listen
    /// for - and the blocking read of that pipe is all the listener thread does. On Windows in
    /// particular, a fault is reported through Structured Exception Handling rather than a
    /// signal; a crash there loses the stack trace that this thread would have printed, and
    /// `AddVectoredExceptionHandler` is what would restore it.
    signal_listener = std::make_unique<SignalListener>(nullptr, fatal_log);
    signal_listener_thread.start(*signal_listener);
#endif
}


}
