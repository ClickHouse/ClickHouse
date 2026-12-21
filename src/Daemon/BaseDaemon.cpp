#pragma clang diagnostic ignored "-Wreserved-identifier"

#include <base/clickhouseGetEnv.h>
#include <base/time.h>
#include <base/pathToString.h>
#include <base/defines.h>
#include <base/errnoToString.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/Settings.h>
#include <Daemon/BaseDaemon.h>
#include <Daemon/CrashWriter.h>

#include <sys/stat.h>
#include <sys/types.h>
#if !defined(OS_WINDOWS)
#include <sys/wait.h>
#include <sys/resource.h>
#endif

#if defined(OS_LINUX)
#include <sys/prctl.h>
#endif
#include <cerrno>
#include <cstring>
#include <fstream>
#include <iostream>
#include <memory>
#include <sstream>
#include <unistd.h>

#include <Poco/Message.h>
#include <Poco/Util/Application.h>
#include <Poco/Exception.h>
#include <Poco/ErrorHandler.h>
#include <Poco/Pipe.h>
#include <Common/ErrorHandlers.h>
#include <Common/SignalHandlers.h>
#include <base/argsToConfig.h>
#include <base/coverage.h>
#include <base/scope_guard.h>

#include <IO/WriteBufferFromFileDescriptorDiscardOnFailure.h>
#include <IO/ReadHelpers.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/FilesystemIsolation.h>
#include <Common/Jemalloc.h>
#include <Common/getMultipleKeysFromConfig.h>
#include <Common/CoverageCollection.h>
#include <Common/ClickHouseRevision.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/Config/getConfigPath.h>
#include <Common/SymbolIndex.h>
#include <Common/getExecutablePath.h>
#include <Common/Elf.h>
#include <Common/setThreadName.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>
#include <filesystem>

#include <Loggers/OwnFormattingChannel.h>
#include <Loggers/OwnJSONPatternFormatter.h>
#include <Loggers/OwnPatternFormatter.h>
#include <Loggers/OwnSplitChannel.h>

#include <Common/config_version.h>

#if defined(OS_DARWIN)
#   pragma clang diagnostic ignored "-Wunused-macros"
// NOLINTNEXTLINE(bugprone-reserved-identifier)
#   define _XOPEN_SOURCE 700  // ucontext is not available without _XOPEN_SOURCE
#endif
#if !defined(OS_WINDOWS)
#include <ucontext.h>
#endif

namespace fs = std::filesystem;

#if defined(OS_LINUX)
extern char ** environ;
#endif

namespace DB
{
    namespace ErrorCodes
    {
        extern const int SYSTEM_ERROR;
        extern const int LOGICAL_ERROR;
        extern const int NOT_IMPLEMENTED;
    }
}

using namespace DB;


[[maybe_unused]] static bool getenvBool(const char * name)
{
    bool res = false;
    const char * env_var = clickhouseGetEnv(name);
    if (env_var && 0 == strcmp(env_var, "1"))
        res = true;
    return res;
}


static std::string createDirectory(const std::string & file)
{
    fs::path path = fs::path(file).parent_path();
    if (path.empty())
        return "";
    fs::create_directories(path);
    return pathToGenericString(path);
}


static bool tryCreateDirectories(Poco::Logger * logger, const std::string & path)
{
    try
    {
        fs::create_directories(path);
        return true;
    }
    catch (...)
    {
        LOG_WARNING(logger, "{}: when creating {}, {}", __PRETTY_FUNCTION__, path, getCurrentExceptionMessage(true));
    }
    return false;
}


#if defined(OS_LINUX)
/// Unlike the `argv` of the application, this still contains the name of the application (`clickhouse server ...`).
static VectorWithMemoryTracking<std::string> readCommandLine()
{
    VectorWithMemoryTracking<std::string> args;
    std::ifstream in("/proc/self/cmdline");
    for (std::string arg; std::getline(in, arg, '\0');)
        args.push_back(arg);
    return args;
}
#endif


/// Blocks until the watchdog closes the pipe, so the child notifies the service manager after the watchdog.
static void waitForWatchdog(Poco::Pipe & notify_sync)
{
    notify_sync.close(Poco::Pipe::CLOSE_WRITE);
    char buf[1];
    if (0 != notify_sync.readBytes(buf, sizeof(buf)))
        throw Poco::Exception("Unexpected result while waiting for watchdog synchronization pipe to close.");
}


void BaseDaemon::loadConfiguration()
{
    /** If the program is not run in daemon mode and 'config-file' is not specified,
      *  then we use config from the 'config.xml', 'config.yaml' or 'config.yml' file in current directory,
      *  but will log to console (or use parameters --log-file, --errorlog-file from command line)
      *  instead of using files specified in the config.
      * (It's convenient to log in console when you start server without any command line parameters.)
      */
    if (config().has("config-file"))
    {
        /// An explicitly requested configuration file is used as is: substituting a different file for it
        /// would silently start the server with a configuration the user did not ask for.
        config_path = config().getString("config-file");
    }
    else
    {
        /// A configuration file can be written in XML or in YAML, so the default one is looked up with
        /// every supported extension, not only with `.xml`.
        config_path = getConfigPathForAnySupportedFormat(getDefaultConfigFileName());
    }

    ConfigProcessor config_processor(config_path, false, true);
    ConfigProcessor::setConfigPath(pathToGenericString(fs::path(config_path).parent_path()));
    loaded_config = config_processor.loadConfig(/* allow_zk_includes = */ true);
    config().add(loaded_config.configuration.duplicate(), "default", PRIO_DEFAULT, false);
}


BaseDaemon::BaseDaemon()
    : original_working_directory(pathToGenericString(fs::current_path()))
{
}


BaseDaemon::~BaseDaemon()
{
    try
    {
#if !defined(OS_WINDOWS)
        stopSignalListener();
        HandledSignals::instance().reset();
#endif
    }
    catch (...)
    {
        tryLogCurrentException(&logger());
    }

    stopLogging();
}


void BaseDaemon::terminate()
{
    if (::raise(SIGTERM) != 0)
        throw Poco::SystemException("cannot terminate process");
}

void BaseDaemon::kill()
{
    dumpCoverageReportIfPossible();
    pid_file.reset();
    /// Exit with the same code as it is usually set by shell when process is terminated by SIGKILL.
    /// It's better than doing 'raise' or 'kill', because they have no effect for 'init' process (with pid = 0, usually in Docker).
#if defined(OS_WINDOWS)
    /// There is no `SIGKILL` on Windows; 9 is the number it has everywhere else.
    _exit(128 + 9);
#else
    _exit(128 + SIGKILL);
#endif
}

std::string BaseDaemon::getDefaultCorePath() const
{
    return "/opt/cores/";
}

std::string BaseDaemon::getDefaultConfigFileName() const
{
    return "config.xml";
}

/// `BaseDaemon` is the harness for `clickhouse-server` and `clickhouse-keeper`, neither of which
/// is built for Windows: the parts below are POSIX process and signal management with no Windows
/// counterpart - a `fork`-based watchdog, a signal-handler pipe, a walk of `/proc/self/fd`. The
/// class itself still has to exist, because `SystemLog` and `AsynchronousMetrics` ask
/// `BaseDaemon::tryGetInstance` whether they are running inside a daemon (on Windows they never
/// are). So these report that they were not ported rather than pretending to have run.
void BaseDaemon::closeFDs()
{
#if defined(OS_WINDOWS)
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "closeFDs is not implemented on Windows");
#else

#if !defined(USE_XRAY)
    /// NOTE: may benefit from close_range() (linux 5.9+)
#if defined(OS_FREEBSD) || defined(OS_DARWIN)
    fs::path proc_path{"/dev/fd"};
#else
    fs::path proc_path{"/proc/self/fd"};
#endif

    const auto & signal_pipe = HandledSignals::instance().signal_pipe;
    /// With `--daemon`, the process that was started waits on it until the initialization is done.
    const int daemon_launcher_fd = getDaemonLauncherDescriptor();
    if (fs::is_directory(proc_path)) /// Hooray, proc exists
    {
        /// in /proc/self/fd directory filenames are numeric file descriptors.
        /// Iterate directory separately from closing fds to avoid closing iterated directory fd.
        VectorWithMemoryTracking<int> fds;
        for (const auto & path : fs::directory_iterator(proc_path))
            fds.push_back(parse<int>(path.path().filename()));

        for (const auto & fd : fds)
        {
            if (fd > 2 && fd != signal_pipe.fds_rw[0] && fd != signal_pipe.fds_rw[1] && fd != daemon_launcher_fd)
            {
                int err = ::close(fd);
                /// NOTE: it is OK to ignore error here since at least one fd
                /// is already closed (for proc_path), and there can be some
                /// tricky cases, likely.
                (void)err;
            }
        }
    }
    else
    {
        int max_fd = -1;
#if defined(_SC_OPEN_MAX)
        // fd cannot be > INT_MAX
        max_fd = static_cast<int>(sysconf(_SC_OPEN_MAX));
        if (max_fd == -1)
#endif
            max_fd = 256; /// bad fallback
        for (int fd = 3; fd < max_fd; ++fd)
        {
            if (fd != signal_pipe.fds_rw[0] && fd != signal_pipe.fds_rw[1] && fd != daemon_launcher_fd)
            {
                int err = ::close(fd);
                /// NOTE: it is OK to get EBADF here, since it is simply
                /// iterator over all possible fds, without any checks does
                /// this process has this fd or not.
                (void)err;
            }
        }
    }
#endif
#endif
}


void BaseDaemon::initialize(Application & self)
{
    try
    {
        initializeImpl(self);
    }
    catch (...)
    {
        /// With `--daemon`, the process that was started shows what the daemon writes to stderr until the initialization
        /// is done, but stderr may be already redirected to a log file at this point.
#if !defined(OS_WINDOWS)
        reportErrorToDaemonLauncher(getCurrentExceptionMessage(false));
#endif
        throw;
    }
}

void BaseDaemon::initializeImpl(Application & self)
{
    closeFDs();
    ServerApplication::initialize(self);

    /// now highest priority (lowest value) is PRIO_APPLICATION = -100, we want higher!
    argsToConfig(argv(), config(), PRIO_APPLICATION - 100);

    bool is_daemon = config().getBool("application.runAsDaemon", false);
    if (is_daemon)
    {
        /** When creating pid file and looking for config, will search for paths relative to the working path of the program when started.
          */
        std::string path = pathToGenericString(fs::path(config().getString("application.path")).replace_filename(""));
        if (0 != chdir(path.c_str()))
            throw Poco::Exception("Cannot change directory to " + path);
    }

    loadConfiguration();

#if defined(__ELF__) && !defined(OS_FREEBSD) && WITH_COVERAGE_DEPTH
    /// As early as possible, so that the coverage of the startup (and of its failure) is attributed too.
    initCoverageFromEnvironment(config().getString("logger.log", ""));
#endif

    /// This must be done before creation of any files (including logs).
#if !defined(OS_WINDOWS)
    /// Windows has no umask: permissions on a created file come from the parent directory's ACL,
    /// and there is no process-wide mask to subtract from them.
    mode_t umask_num = 0027;
    if (config().has("umask"))
    {
        std::string umask_str = config().getString("umask");
        std::stringstream stream; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        stream << umask_str;
        stream >> std::oct >> umask_num;
    }
    umask(umask_num);
#endif

    /// It decrypts the encrypted elements of the configuration, so that the values read from `config` below are
    /// plain. It also writes the preprocessed configuration into the `path` of the configuration file, which may be
    /// hidden by the isolation of the filesystem in `beforeStartingThreads`.
    ConfigProcessor(config_path).savePreprocessedConfig(loaded_config, ""
#if USE_SSL
    , true // skip loading encryption keys from ZK
#endif
    );

    /// No thread but the background threads of jemalloc has been started up to this point, and `Jemalloc::setup`
    /// below configures them.
    beforeStartingThreads();

#if USE_JEMALLOC
    Jemalloc::setup(
        config().getBool(Jemalloc::config_enable_global_profiler, Jemalloc::default_enable_global_profiler),
        config().getBool(Jemalloc::config_enable_background_threads, Jemalloc::default_enable_background_threads),
        config().getUInt64(Jemalloc::config_max_background_threads_num, Jemalloc::default_max_background_threads_num),
        config().getBool(Jemalloc::config_collect_global_profile_samples_in_trace_log, Jemalloc::default_collect_global_profile_samples_in_trace_log),
        config().getUInt64(Jemalloc::config_profiler_sampling_rate, Jemalloc::default_profiler_sampling_rate));
#endif

#if defined(OS_LINUX)
    /// Configure RLIMIT_SIGPENDING
    /// (query profiler creates lots of timers - timer_create(), and this requires slot in pending signals)
    if (auto pending_signals = config().getUInt64("pending_signals", 0); pending_signals > 0)
    {
        struct rlimit rlim{};
        if (getrlimit(RLIMIT_SIGPENDING, &rlim))
            throw Poco::Exception("Cannot getrlimit");

        /// Only adjust if the current soft limit is below the requested value.
        if (rlim.rlim_cur < pending_signals)
        {
            rlim_t old_cur = rlim.rlim_cur;
            rlim_t old_max = rlim.rlim_max;

            /// Raise hard limit only if needed (requires CAP_SYS_RESOURCE).
            /// (Note it is "unlimited" compatible, since it is rlim_t(-1))
            rlim.rlim_max = std::max<rlim_t>(rlim.rlim_max, pending_signals);

            rlim.rlim_cur = pending_signals;

            if (setrlimit(RLIMIT_SIGPENDING, &rlim))
                std::cerr << "Cannot set RLIMIT_SIGPENDING (soft=" << old_cur << ", hard=" << old_max << ") to " << pending_signals << std::endl;
            else
                std::cerr << "Set RLIMIT_SIGPENDING from (soft=" << old_cur << ", hard=" << old_max << ") to " << pending_signals << std::endl;
        }
    }
#endif

    /// This must be done before any usage of DateLUT. In particular, before any logging.
    if (config().has("timezone"))
    {
        const std::string config_timezone = config().getString("timezone");
        if (0 != setenv("TZ", config_timezone.data(), 1)) // NOLINT(concurrency-mt-unsafe) // ok if not called concurrently with other setenv/getenv
            throw Poco::Exception("Cannot setenv TZ variable");

        tzset();
        DateLUT::setDefaultTimezone(config_timezone);
    }

    std::string log_path = config().getString("logger.log", "");
    if (!log_path.empty())
        log_path = pathToGenericString(fs::path(log_path).replace_filename(""));

    /** Redirect stdout, stderr to separate files in the log directory (or in the specified file).
      * Some libraries write to stderr in case of errors in debug mode,
      *  and this output makes sense even if the program is run in daemon mode.
      * We have to do it before buildLoggers, for errors on logger initialization will be written to these files.
      * If logger.stderr is specified then stderr will be forcibly redirected to that file.
      */
    if ((!log_path.empty() && is_daemon) || config().has("logger.stderr"))
    {
        std::string stderr_path = config().getString("logger.stderr", log_path + "/stderr.log");

        /// Check that stderr is writable before freopen(),
        /// since freopen() will make stderr invalid on error,
        /// and logging to stderr will be broken,
        /// so the following code (that is used in every program) will not write anything:
        ///
        ///     int main(int argc, char ** argv)
        ///     {
        ///         try
        ///         {
        ///             SomeApp app;
        ///             return app.run(argc, argv);
        ///         }
        ///         catch (...)
        ///         {
        ///             std::cerr << getCurrentExceptionMessage(true) << "\n";
        ///             return 1;
        ///         }
        ///     }
        if (access(stderr_path.c_str(), W_OK))
        {
            int fd = creat(stderr_path.c_str(), 0600);
            if (fd == -1 && errno != EEXIST)
                throw Poco::OpenFileException("File " + stderr_path + " (logger.stderr) is not writable");
            if (fd != -1)
            {
                [[maybe_unused]] int err = ::close(fd);
                chassert(!err || errno == EINTR);
            }
        }

        /// With `--daemon`, to show an error in the rest of the initialization to the user.
#if !defined(OS_WINDOWS)
        preserveStderrForDaemonLauncher();
#endif

        /// musl defines `stderr` and `stdout` as recursive macros `(stderr)` / `(stdout)`,
        /// which trigger `-Wdisabled-macro-expansion` when used as function arguments.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        if (!freopen(stderr_path.c_str(), "a+", stderr))
            throw Poco::OpenFileException("Cannot attach stderr to " + stderr_path);

        /// Disable buffering for stderr
        setbuf(stderr, nullptr); // NOLINT(cert-msc24-c,cert-msc33-c, bugprone-unsafe-functions)
#pragma clang diagnostic pop
    }

    if ((!log_path.empty() && is_daemon) || config().has("logger.stdout"))
    {
        std::string stdout_path = config().getString("logger.stdout", log_path + "/stdout.log");
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        if (!freopen(stdout_path.c_str(), "a+", stdout))
            throw Poco::OpenFileException("Cannot attach stdout to " + stdout_path);
#pragma clang diagnostic pop
    }

    /// Change path for logging.
    if (!log_path.empty())
    {
        std::string path = createDirectory(log_path);
        if (is_daemon
            && chdir(path.c_str()) != 0)
            throw Poco::Exception("Cannot change directory to " + path);
    }
    else
    {
        if (is_daemon
            && chdir("/tmp") != 0)
            throw Poco::Exception("Cannot change directory to /tmp");
    }

    /// sensitive data masking rules are not used here
    buildLoggers(config(), logger(), self.commandName());

    /// After initialized loggers but before initialized signal handling.
    if (should_setup_watchdog)
        setupWatchdog();
    else if (watchdog_pid != 0)
        logger().information(fmt::format("Started by the watchdog with pid {} as a new process image", watchdog_pid));

    /// Create pid file. With the filesystem isolation, the supervisor outside of it has created it, with its own PID,
    /// and it sends the signals it gets to this process from now on.
    const auto filesystem_isolation = getFilesystemIsolationStatus();
    if (filesystem_isolation && filesystem_isolation->created_pid_namespace)
        registerFilesystemIsolationServingProcess();
    else if (config().has("pid"))
        pid_file.emplace(config().getString("pid"), StatusFile::write_pid);

    if (is_daemon)
    {
        /** Change working directory to the directory to write core dumps.
          * We have to do it after buildLoggers, because there is the case when config files was in current directory.
          */

        std::string core_path = config().getString("core_path", "");
        if (core_path.empty())
            core_path = getDefaultCorePath();

        tryCreateDirectories(&logger(), core_path);

        if (!(fs::exists(core_path) && fs::is_directory(core_path)))
        {
            core_path = !log_path.empty() ? log_path : "/opt/";
            tryCreateDirectories(&logger(), core_path);
        }

        if (0 != chdir(core_path.c_str()))
            throw Poco::Exception("Cannot change directory to " + core_path);
    }

    initializeTerminationAndSignalProcessing();
    logRevision();

    for (const auto & key : getMultipleKeysFromConfig(config(), "", "graphite"))
    {
        graphite_writers.emplace(key, std::make_unique<GraphiteWriter>(key));
    }

    /// With `--daemon`, the process that was started waits until here, and shows what the daemon writes to stdout and
    /// stderr until then, so that an error in the configuration, or a log or pid file that cannot be opened, is seen.
    /// After that, the errors go to the logs.
#if !defined(OS_WINDOWS)
    detachFromDaemonLauncher(true);
#endif
}


extern const char * GIT_HASH;

void BaseDaemon::initializeTerminationAndSignalProcessing()
{
#if defined(OS_WINDOWS)
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Signal handling is not implemented on Windows");
#else

    CrashWriter::initialize(config());
    if (config().getBool("send_crash_reports.enabled", false)
        && config().getBool("send_crash_reports.send_logical_errors", false)
        && CrashWriter::initialized())
    {
        LOG_DEBUG(&logger(), "Sending logical errors is enabled");
        Exception::callback = [](std::string_view format_string, int code, bool remote, const Exception::Trace & trace)
        {
            if (!remote && code == ErrorCodes::LOGICAL_ERROR)
            {
                CrashWriter::FramePointers frame_pointers;
                for (size_t i = 0; i < trace.size(); ++i)
                    frame_pointers[i] = trace[i];
                CrashWriter::onException(code, format_string, frame_pointers, /* offset= */ 0, trace.size());
            }
        };
    }

    /// We want to avoid SIGPIPE when working with sockets and pipes, and just handle return value/errno instead.
    blockSignals({SIGPIPE});
    /// Inherited by every thread created from here on: only the signal listener unblocks them (see `SignalListener::run`).
    blockSignals(processDirectedHandledSignals());

    /// Setup signal handlers.
    HandledSignals::instance().setupTerminateHandler();
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    HandledSignals::instance().setupCommonTerminateRequestSignalHandlers();
    HandledSignals::instance().addSignalHandler({SIGHUP}, closeLogsSignalHandler, true);
    HandledSignals::instance().addSignalHandler({SIGCHLD}, childSignalHandler, true);

    /// Set up Poco ErrorHandler for Poco Threads.
    static KillingErrorHandler killing_error_handler;
    Poco::ErrorHandler::set(&killing_error_handler);

#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// Without signals nothing ever writes to the signal pipe, so there is nothing to listen
    /// for - and the blocking read of that pipe is all the listener thread does.
    signal_listener = std::make_unique<SignalListener>(this, getLogger("BaseDaemon"), [this](int, bool) { onTerminateRequestSignal(); });
#endif

#if (defined(__ELF__) && !defined(OS_FREEBSD)) || defined(OS_DARWIN)
    /// Without building the symbol index: the signal listener builds it in the background (see `SignalListener::run`).
    build_id = SymbolIndex::getSelfBuildIDHex();
#endif

    startSignalListener();

#if defined(OS_LINUX)
    std::string executable_path = getExecutablePath();

    if (!executable_path.empty())
        stored_binary_hash = Elf(executable_path).getStoredBinaryHash();
#endif
#endif
}

void BaseDaemon::startSignalListener()
{
#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// The signal listener thread drains the signal pipe; it unblocks the process-directed signals only while it waits.
    /// Poco already blocks `SIGQUIT`, `SIGTERM` and `SIGPIPE` in every thread it starts, but not the rest
    /// of the asynchronously delivered handled signals. Block them here, so that the thread inherits the
    /// mask at creation (doing it inside `SignalListener::run` would leave a window right after the start),
    /// and restore the mask of this thread afterwards.
    ///
    /// This is what makes it possible to keep every thread out of the signal handling path for a while:
    /// see `remapExecutable` in `Server::main`, which unmaps the code of the handlers themselves.
    BlockSignalsScope block_signals(asynchronousHandledSignals());
    signal_listener_thread.start(*signal_listener);
    signal_listener_thread_started = true;
#endif
}

void BaseDaemon::stopSignalListener()
{
#if defined(OS_HAS_SIGNAL_HANDLERS)
    if (!signal_listener_thread_started)
        return;

    /// `isRunning` only reports that Poco still has a runnable target. A listener which has already
    /// returned still has a joinable native thread, so always join a started listener. Only send the
    /// stop request while it can still consume it.
    if (signal_listener_thread.isRunning())
        writeSignalIDtoSignalPipe(SignalListener::StopThread);
    signal_listener_thread.join();
    signal_listener_thread_started = false;
#endif
}

void BaseDaemon::logRevision() const
{
    logger().information("Starting " + std::string{VERSION_FULL}
        + " (revision: " + std::to_string(ClickHouseRevision::getVersionRevision())
        + ", git hash: " + std::string(GIT_HASH)
        + ", build id: " + (build_id.empty() ? "<unknown>" : build_id) + ")"
        + ", PID " + std::to_string(getpid()));
}

void BaseDaemon::defineOptions(Poco::Util::OptionSet & new_options)
{
    new_options.addOption(
        Poco::Util::Option("config-file", "C", "load configuration from a given file")
            .required(false)
            .repeatable(false)
            .argument("<file>")
            .binding("config-file"));

    new_options.addOption(
        Poco::Util::Option("log-file", "L", "use given log file")
            .required(false)
            .repeatable(false)
            .argument("<file>")
            .binding("logger.log"));

    new_options.addOption(
        Poco::Util::Option("errorlog-file", "E", "use given log file for errors only")
            .required(false)
            .repeatable(false)
            .argument("<file>")
            .binding("logger.errorlog"));

    new_options.addOption(
        Poco::Util::Option("pid-file", "P", "use given pidfile")
            .required(false)
            .repeatable(false)
            .argument("<file>")
            .binding("pid"));

    Poco::Util::ServerApplication::defineOptions(new_options);
}

void BaseDaemon::onTerminateRequestSignal()
{
    is_cancelled = true;
}

void BaseDaemon::waitForTerminationRequest()
{
#if defined(OS_HAS_SIGNAL_HANDLERS)
    signal_listener->waitForTerminationRequest();
#else
    /// There is no listener without signals, and nothing could deliver a termination request to it
    /// anyway: waiting here would block forever. Daemon-style entry points are not supported on
    /// such a platform, so say so instead of hanging or dereferencing a null listener.
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED, "Waiting for a termination request requires POSIX signals, which this platform does not have");
#endif
}


void BaseDaemon::shouldSetupWatchdog(char * argv0_)
{
    should_setup_watchdog = true;
    argv0 = argv0_;
}


bool BaseDaemon::setupWatchdogChild([[maybe_unused]] const char * argv0_)
{
#if defined(OS_LINUX)
    const char * env_pid = getenv("CLICKHOUSE_WATCHDOG_PID"); // NOLINT(concurrency-mt-unsafe)
    if (!env_pid)
        return false;

    pid_t pid = 0;
    bool parsed = tryParse(pid, env_pid) && pid > 0;
    /// Cleared (empty = absent) for the processes that the server starts: `unsetenv` is trapped in debug builds.
    (void)setenv("CLICKHOUSE_WATCHDOG_PID", "", 1); // NOLINT(concurrency-mt-unsafe)
    if (!parsed)
        return false;

    /// `execve` of a binary with file capabilities resets the parent-death signal.
    if (0 != prctl(PR_SET_PDEATHSIG, SIGKILL))
    {
        std::cerr << "Cannot do prctl to ask termination with the watchdog: " << errnoToString() << std::endl;
        _exit(EXIT_FAILURE);
    }
    if (getppid() != pid)
    {
        std::cerr << "The watchdog (pid " << pid << ") that started this process has exited" << std::endl;
        _exit(EXIT_FAILURE);
    }

    if (getenvBool("CLICKHOUSE_WATCHDOG_NOT_DUMPABLE"))
    {
        (void)setenv("CLICKHOUSE_WATCHDOG_NOT_DUMPABLE", "", 1); // NOLINT(concurrency-mt-unsafe)
        if (0 != prctl(PR_SET_DUMPABLE, 0))
        {
            std::cerr << "Cannot make the process not dumpable like the watchdog: " << errnoToString() << std::endl;
            _exit(EXIT_FAILURE);
        }
    }

    /// `execve("/proc/self/exe")` names the process `exe`.
    std::string_view name(argv0_);
    if (auto slash = name.rfind('/'); slash != std::string_view::npos)
        name.remove_prefix(slash + 1);
    (void)prctl(PR_SET_NAME, std::string(name).c_str());

    watchdog_pid = pid;
    return true;
#else
    return false;
#endif
}


bool BaseDaemon::shouldDetach() const
{
    return watchdog_pid == 0;
}


void BaseDaemon::setupWatchdog()
{
#if defined(OS_WINDOWS)
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The watchdog is not implemented on Windows");
#else

    /// Initialize in advance to avoid double initialization in forked processes.
    DateLUT::serverTimezoneInstance();

    std::string original_process_name;
    if (argv0)
        original_process_name = argv0;

    bool restart = getenvBool("CLICKHOUSE_WATCHDOG_RESTART");
    bool forward_signals = !getenvBool("CLICKHOUSE_WATCHDOG_NO_FORWARD");
    [[maybe_unused]] bool ignores_signals = false;

#if defined(OS_LINUX)
    /// Between `fork` and `execve` the child only makes system calls, so the argv and environment are built here.
    VectorWithMemoryTracking<std::string> exec_args = readCommandLine();
    if (exec_args.empty())
        throw Exception(ErrorCodes::SYSTEM_ERROR,
            "Cannot read /proc/self/cmdline to re-execute the server; "
            "set CLICKHOUSE_WATCHDOG_ENABLE=0 to run the server without the watchdog");

    VectorWithMemoryTracking<std::string> exec_env;
    for (char ** var = environ; *var; ++var)
    {
        std::string_view entry(*var);
        if (!entry.starts_with("CLICKHOUSE_WATCHDOG_PID=") && !entry.starts_with("CLICKHOUSE_WATCHDOG_NOT_DUMPABLE="))
            exec_env.emplace_back(entry);
    }
    exec_env.push_back(fmt::format("CLICKHOUSE_WATCHDOG_PID={}", getpid()));
    if (1 != prctl(PR_GET_DUMPABLE))
        exec_env.emplace_back("CLICKHOUSE_WATCHDOG_NOT_DUMPABLE=1");

    VectorWithMemoryTracking<char *> exec_argv;
    for (auto & arg : exec_args)
        exec_argv.push_back(arg.data());
    exec_argv.push_back(nullptr);

    VectorWithMemoryTracking<char *> exec_envp;
    for (auto & var : exec_env)
        exec_envp.push_back(var.data());
    exec_envp.push_back(nullptr);
#endif

    while (true)
    {
        /// This pipe is used to synchronize notifications to the service manager from the child process
        /// to be sent after the notifications from the parent process.
        Poco::Pipe notify_sync;

        static pid_t pid = -1;
        /// Temporarily close the logging thread and reopen it in the child process later
        auto * async_channel = dynamic_cast<OwnAsyncSplitChannel *>(logger().getChannel());
        if (async_channel)
            async_channel->closeAndJoinThreads();
        pid = fork();

#if defined(OS_LINUX)
        int exec_errno = 0;
        bool no_working_directory = false;
        if (0 == pid)
        {
            /// The parent-death signal is set again and checked after `execve`, see `setupWatchdogChild`.
            (void)prctl(PR_SET_PDEATHSIG, SIGKILL);
            waitForWatchdog(notify_sync);
            notify_sync.close();
            if (ignores_signals)
                for (int sig : {SIGHUP, SIGINT, SIGQUIT, SIGTERM})
                    (void)signal(sig, SIG_DFL);
            /// The server user may be unable to enter the launch directory, but the new image needs a working directory.
            char working_directory[PATH_MAX];
            if (0 == chdir(original_working_directory.c_str()) || getcwd(working_directory, sizeof(working_directory)))
                execve("/proc/self/exe", exec_argv.data(), exec_envp.data());
            else
                no_working_directory = true;
            exec_errno = errno;
        }
#endif

#if USE_JEMALLOC
        if (0 == pid)
        {
            /// Re-apply jemalloc settings after fork because background threads
            /// and other jemalloc state do not survive across fork.
            Jemalloc::setup(
                config().getBool(Jemalloc::config_enable_global_profiler, Jemalloc::default_enable_global_profiler),
                config().getBool(Jemalloc::config_enable_background_threads, Jemalloc::default_enable_background_threads),
                config().getUInt64(Jemalloc::config_max_background_threads_num, Jemalloc::default_max_background_threads_num),
                config().getBool(Jemalloc::config_collect_global_profile_samples_in_trace_log, Jemalloc::default_collect_global_profile_samples_in_trace_log),
                config().getUInt64(Jemalloc::config_profiler_sampling_rate, Jemalloc::default_profiler_sampling_rate));
        }
#endif

        /// The watchdog logs synchronously: it calls `_exit` right after logging how the child ended.
        if (async_channel && pid == 0)
            async_channel->open();

        if (-1 == pid)
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot fork");

        if (0 == pid)
        {
            updateCurrentThreadIdAfterFork();
#if defined(OS_LINUX)
            ErrnoException exception(
                no_working_directory
                    ? fmt::format(
                          "Cannot re-execute the server binary: cannot enter the launch directory {} "
                          "and cannot get the current working directory",
                          original_working_directory)
                    : std::string(
                          "Cannot re-execute the server binary /proc/self/exe; "
                          "set CLICKHOUSE_WATCHDOG_ENABLE=0 to run the server without the watchdog"),
                ErrorCodes::SYSTEM_ERROR, exec_errno);
            logger().fatal(exception.message());
            throw exception; /// NOLINT
#else
            logger().information("Forked a child process to watch");
            waitForWatchdog(notify_sync);
            return;
#endif
        }

#if defined(OS_LINUX)
        /// Tell the service manager the actual main process is not this one but the forked process
        /// because it is going to be serving the requests and it is going to send "READY=1" notification
        /// when it is fully started.
        /// NOTE: we do this right after fork() and then notify the child process to "unblock" so that it finishes initialization
        /// and sends "READY=1" after we have sent "MAINPID=..."
        systemdNotify(fmt::format("MAINPID={}\n", pid));
#endif

        /// Close the pipe after notifying the service manager.
        /// The child process is waiting for the pipe to be closed.
        notify_sync.close();

        /// With `--daemon`, the child process tells the process that was started when it has initialized,
        /// and the watchdog, which stays in the background, must not hold the terminal of the user. It keeps the socket
        /// that the process that was started waits on: if the child dies before it has initialized and the watchdog
        /// restarts it, the new child tells it instead.
        releaseDaemonLauncherStreams();

        /// Change short thread name and process name.
        DB::setThreadName(ThreadName::CLICKHOUSE_WATCH);

        if (argv0)
        {
            const char * new_process_name = "clickhouse-watchdog";
            memset(argv0, 0, original_process_name.size());
            memcpy(argv0, new_process_name, std::min(strlen(new_process_name), original_process_name.size()));
        }

        /// If streaming compression of logs is used then we write watchdog logs to cerr
        if (config().getString("logger.stream_compress", "false") == "true")
        {
            Poco::AutoPtr<OwnPatternFormatter> pf = getFormatForChannel(config(), "console");
            Poco::AutoPtr<OwnFormattingChannel> log = new OwnFormattingChannel(pf, new Poco::ConsoleChannel);
            logger().setChannel(log);
        }

        /// Concurrent writing logs to the same file from two threads is questionable on its own,
        /// but rotating them from two threads is disastrous.
        if (auto * channel = dynamic_cast<OwnSplitChannelBase *>(logger().getChannel()))
        {
            channel->setChannelProperty("FileLog", Poco::FileChannel::PROP_ROTATION, "never");
            channel->setChannelProperty("FileLog", Poco::FileChannel::PROP_ROTATEONOPEN, "false");
        }

        logger().information(fmt::format("Will watch for the process with pid {}", pid));

        /// Forward signals to the child process.
        if (forward_signals)
        {
            HandledSignals::instance().addSignalHandler(
                {SIGHUP, SIGINT, SIGQUIT, SIGTERM},
                [](int sig, siginfo_t *, void *)
                {
                    /// Forward all signals except INT as it can be send by terminal to the process group when user press Ctrl+C,
                    /// and we process double delivery of this signal as immediate termination.
                    if (sig == SIGINT)
                        return;

                    const char * error_message = "Cannot forward signal to the child process.\n";
                    if (0 != ::kill(pid, sig))
                    {
                        auto res = write(STDERR_FILENO, error_message, strlen(error_message));
                        (void)res;
                    }
                },
                false);
        }
        else
        {
            for (const auto & sig : {SIGHUP, SIGINT, SIGQUIT, SIGTERM})
            {
                if (SIG_ERR == signal(sig, SIG_IGN))
                {
                    char * signal_description = strsignal(sig); // NOLINT(concurrency-mt-unsafe)
                    throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot ignore {}", signal_description);
                }
            }
            ignores_signals = true;
        }

        int status = 0;
        do
        {
            // Close log files to prevent keeping descriptors of unlinked rotated files.
            // On next log write files will be reopened.
            closeLogs(logger());

            if (-1 != waitpid(pid, &status, WUNTRACED | WCONTINUED) || errno == ECHILD)
            {
                if (WIFSTOPPED(status))
                    logger().warning(fmt::format("Child process was stopped by signal {}.", WSTOPSIG(status)));
                else if (WIFCONTINUED(status))
                    logger().warning(fmt::format("Child process was continued."));
                else
                    break;
            }
            else if (errno != EINTR)
                throw Poco::Exception("Cannot waitpid, errno: " + errnoToString());
        } while (true);

        if (errno == ECHILD)
        {
            logger().information("Child process no longer exists.");
            _exit(WEXITSTATUS(status));
        }

        if (WIFEXITED(status))
        {
            logger().information(fmt::format("Child process exited normally with code {}.", WEXITSTATUS(status)));
            _exit(WEXITSTATUS(status));
        }

        int exit_code = 0;

        if (WIFSIGNALED(status))
        {
            int sig = WTERMSIG(status);

            exit_code = 128 + sig;

            if (sig == SIGKILL)
            {
                logger().fatal(fmt::format("Child process was terminated by signal {} (KILL)."
                    " If it is not done by 'forcestop' command or manually,"
                    " the possible cause is OOM Killer (see 'dmesg' and look at the '/var/log/kern.log' for the details).", sig));
            }
            else
            {
                logger().fatal(fmt::format("Child process was terminated by signal {}.", sig));

                if (sig == SIGINT || sig == SIGTERM || sig == SIGQUIT)
                    _exit(exit_code);
            }
        }
        else
        {
            // According to POSIX, this should never happen.
            logger().fatal("Child process was not exited normally by unknown reason.");
            exit_code = 42;
        }

        if (restart)
        {
            logger().information("Will restart.");
            if (argv0)
                memcpy(argv0, original_process_name.c_str(), original_process_name.size());
        }
        else
            _exit(exit_code);
    }
#endif
}


String BaseDaemon::getStoredBinaryHash() const
{
    return stored_binary_hash;
}

#if defined(OS_LINUX)
void systemdNotify(const std::string_view & command)
{
    /// With the filesystem isolation, through the supervisor outside of it, which is the main process for systemd.
    if (notifyFilesystemIsolationSupervisor(command))
        return;

    const char * path = clickhouseGetEnv("NOTIFY_SOCKET");

    if (path == nullptr)
        return; /// not using systemd

    int s = socket(AF_UNIX, SOCK_DGRAM | SOCK_CLOEXEC, 0);

    if (s == -1)
        throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Can't create UNIX socket for systemd notify");

    SCOPE_EXIT({ close(s); });

    const size_t len = strlen(path);

    struct sockaddr_un addr{};

    addr.sun_family = AF_UNIX;

    if (len < 2 || len > sizeof(addr.sun_path) - 1)
        throw Exception(ErrorCodes::SYSTEM_ERROR, "NOTIFY_SOCKET env var value \"{}\" is wrong.", path);

    memcpy(addr.sun_path, path, len + 1); /// write last zero as well.

    size_t addrlen = offsetof(struct sockaddr_un, sun_path) + len;

    /// '@' means this is Linux abstract socket, per documentation sun_path[0] must be set to '\0' for it.
    if (path[0] == '@')
        addr.sun_path[0] = 0;
    else if (path[0] == '/')
        addrlen += 1; /// non-abstract-addresses should be zero terminated.
    else
        throw Exception(ErrorCodes::SYSTEM_ERROR, "Wrong UNIX path \"{}\" in NOTIFY_SOCKET env var", path);

    const struct sockaddr *sock_addr = reinterpret_cast <const struct sockaddr *>(&addr);

    size_t sent_bytes_total = 0;
    while (sent_bytes_total < command.size())
    {
        auto sent_bytes = sendto(s, command.data() + sent_bytes_total, command.size() - sent_bytes_total, 0, sock_addr, static_cast<socklen_t>(addrlen));
        if (sent_bytes == -1)
        {
            if (errno == EINTR)
                continue;
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Failed to notify systemd, sendto returned error");
        }
        sent_bytes_total += sent_bytes;
    }
}
#endif
