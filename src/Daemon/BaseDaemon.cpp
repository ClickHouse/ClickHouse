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
#include <iostream>
#include <memory>
#include <sstream>
#include <unistd.h>

#include <Poco/Message.h>
#include <Poco/Util/Application.h>
#include <Poco/Util/MapConfiguration.h>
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
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/FilesystemIsolation.h>
#include <Common/Jemalloc.h>
#include <Common/getMultipleKeysFromConfig.h>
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

#if defined(OS_WINDOWS)
#include <base/safeExit.h>
#include <csignal>
#include <Poco/UnWindows.h>
#endif

namespace fs = std::filesystem;

namespace DB
{
    namespace ErrorCodes
    {
        extern const int SYSTEM_ERROR;
        extern const int LOGICAL_ERROR;
        extern const int NOT_IMPLEMENTED;
        extern const int CANNOT_SET_SIGNAL_HANDLER;
    }
}

using namespace DB;


#if defined(OS_WINDOWS)

/// Windows has no signals to ask a process to terminate with. What it has instead:
///  - The events of the console: Ctrl+C, Ctrl+Break and the console being closed. The system reports an event by
///    calling a handler on a thread that it creates for that.
///  - `raise(SIGTERM)` of the C runtime, which is what `SYSTEM SHUTDOWN` and `BaseDaemon::terminate` do. It calls
///    the function set with `signal`, on the thread that calls `raise`.
/// Neither interrupts a thread, so, unlike a signal handler, what runs on a request is ordinary code: it locks
/// a mutex and writes to the log itself, and it needs neither the pipe nor the thread of `SignalListener`.
namespace
{

std::mutex termination_request_mutex;
std::condition_variable termination_request_cv;
/// The daemon to terminate. A request can come at any time and on any thread, so the daemon puts itself here when
/// it has set the handlers, and its destructor removes it under the mutex: a request that is being processed
/// finishes before the daemon is destroyed, and a later one finds no daemon.
BaseDaemon * termination_request_daemon = nullptr;
size_t termination_requests = 0;
/// The daemon is destroyed: whoever has asked it to terminate has nothing more to wait for.
bool termination_finished = false;

/// (`Poco/UnWindows.h` undefines `TRUE` and `FALSE`, hence the bare 0 and 1.)
BOOL WINAPI consoleControlHandler(DWORD control_type)
{
    switch (control_type)
    {
        case CTRL_C_EVENT:
            return BaseDaemon::requestTermination(SIGINT, "Ctrl+C") ? 1 : 0;
        case CTRL_BREAK_EVENT:
            return BaseDaemon::requestTermination(SIGBREAK, "Ctrl+Break") ? 1 : 0;
        case CTRL_CLOSE_EVENT:
        case CTRL_SHUTDOWN_EVENT:
        {
            /// The shutdown of the system is here for the rare case when it is reported, see below.
            const bool closed = control_type == CTRL_CLOSE_EVENT;
            if (!BaseDaemon::requestTermination(SIGTERM, closed ? "the console is closed" : "the system shuts down"))
                return 0;

            /// After these events the system terminates the process as soon as the handler returns, and also when
            /// the handler has not returned in a few seconds. So wait until the main thread has shut the server
            /// down and has destroyed the daemon: the server has all of that time to do it.
            ///
            /// The system calls the handler under the lock of its list of handlers. So this must not wait for the
            /// process to exit, and the main thread must not touch that list (`SetConsoleCtrlHandler`) before it
            /// has let this thread go: it would wait for the lock, and the two would wait for each other until
            /// the system terminates the process.
            std::unique_lock lock(termination_request_mutex);
            termination_request_cv.wait(lock, [] { return termination_finished; });
            return 1;
        }
        default:
            /// `CTRL_LOGOFF_EVENT` is not a request to terminate. A process outside of the session of the user who
            /// logs off gets it as well, such as a server that a service has started, and it has to keep running.
            /// A process of that session is terminated by the system anyway.
            ///
            /// In fact neither that event nor `CTRL_SHUTDOWN_EVENT` is reported to this program in a session of
            /// a user: they are not for a process that has loaded `user32.dll`, which this one has. So a logoff
            /// and a shutdown of the system end the server the way they end any program, without a request.
            return 0;
    }
}

void terminateSignalHandler(int sig)
{
    /// The C runtime resets the action of the signal to the default one, which is to exit, before it calls this.
    signal(sig, terminateSignalHandler);
    BaseDaemon::requestTermination(sig, "SIGTERM");
}

}

bool BaseDaemon::requestTermination(int sig, std::string_view description)
{
    std::lock_guard lock(termination_request_mutex);
    if (!termination_request_daemon)
        return false;

    auto * log = &termination_request_daemon->logger();
    ++termination_requests;
    if (termination_requests > 1)
    {
        LOG_INFO(log, "Received second termination request ({}). Immediately terminate.", description);
        /// Not `_exit`: `safeExit` gives the console back as it was (see `setSafeExitCallback` in programs/main.cpp).
        safeExit(128 + sig);
    }

    LOG_INFO(log, "Received termination request ({})", description);
    termination_request_daemon->onTerminateRequestSignal();
    termination_request_cv.notify_all();
    return true;
}

#endif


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
    fs::path path = pathFromString(file).parent_path();
    if (path.empty())
        return "";
    fs::create_directories(path);
    return pathToGenericString(path);
}


/// `chdir`. On Windows the path is in UTF-8, and `chdir` takes it in the active code page.
static void changeDirectory(const std::string & path)
{
    std::error_code ec;
    fs::current_path(pathFromString(path), ec);
    if (ec)
        throw Poco::Exception("Cannot change directory to " + path);
}


/// Used for the directory of core dumps, which Windows does not have.
[[maybe_unused]] static bool tryCreateDirectories(Poco::Logger * logger, const std::string & path)
{
    try
    {
        fs::create_directories(pathFromString(path));
        return true;
    }
    catch (...)
    {
        LOG_WARNING(logger, "{}: when creating {}, {}", __PRETTY_FUNCTION__, path, getCurrentExceptionMessage(true));
    }
    return false;
}


/// The functions of the C runtime that take a path take it in the active code page on Windows, and the paths of
/// ClickHouse are in UTF-8 there as everywhere (see base/base/pathToString.h). The two below are what `initialize`
/// does with the files of stderr and stdout, for a path in UTF-8.

/// Checks that the file can be written, and creates it if it does not exist.
static bool makeFileWritable(const std::string & path)
{
#if defined(OS_WINDOWS)
    const fs::path wide_path = pathFromString(path);
    if (0 == _waccess(wide_path.c_str(), W_OK))
        return true;
    int fd = _wcreat(wide_path.c_str(), _S_IREAD | _S_IWRITE);
#else
    if (0 == access(path.c_str(), W_OK))
        return true;
    int fd = creat(path.c_str(), 0600);
#endif
    if (fd == -1)
        return errno == EEXIST;
    [[maybe_unused]] int err = ::close(fd);
    chassert(!err || errno == EINTR);
    return true;
}


/// `freopen` of a standard stream, to append to the file.
static bool reopenToAppend(FILE * stream, const std::string & path)
{
#if defined(OS_WINDOWS)
    return nullptr != _wfreopen(pathFromString(path).c_str(), L"a+", stream);
#else
    return nullptr != freopen(path.c_str(), "a+", stream);
#endif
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
    ConfigProcessor::setConfigPath(pathToGenericString(pathFromString(config_path).parent_path()));
    loaded_config = config_processor.loadConfig(/* allow_zk_includes = */ true);
    config().add(loaded_config.configuration.duplicate(), "default", PRIO_DEFAULT, false);
}


BaseDaemon::BaseDaemon()
    : original_working_directory(pathToGenericString(fs::current_path()))
{
}


BaseDaemon::~BaseDaemon()
{
#if defined(OS_WINDOWS)
    bool handlers_are_set = false;
#endif

    try
    {
#if defined(OS_WINDOWS)
        {
            /// Waits for a request that is being processed. A later one finds no daemon.
            std::lock_guard lock(termination_request_mutex);
            if (termination_request_daemon == this)
            {
                termination_request_daemon = nullptr;
                handlers_are_set = true;
            }
        }
        if (handlers_are_set)
            signal(SIGTERM, SIG_DFL);
#else
        stopSignalListener();
        HandledSignals::instance().reset();
#endif
    }
    catch (...)
    {
        tryLogCurrentException(&logger());
    }

    stopLogging();

#if defined(OS_WINDOWS)
    if (handlers_are_set)
    {
        /// The handler of the console that waits for the server to shut down (see `consoleControlHandler`) can
        /// return now, after which the system terminates the process: the log is flushed by this point. Only
        /// then the handler is removed, see there.
        {
            std::lock_guard lock(termination_request_mutex);
            termination_finished = true;
        }
        termination_request_cv.notify_all();
        SetConsoleCtrlHandler(consoleControlHandler, 0);
    }
#endif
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

void BaseDaemon::closeFDs()
{
#if defined(OS_WINDOWS)
    /// Nothing to close. On POSIX a process gets every descriptor that the process that started it has not marked
    /// as close-on-exec. On Windows it gets only the handles that were made inheritable on purpose, which in
    /// practice are the standard ones, and it has no supported way to list its handles to close the others.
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
        reportErrorToDaemonLauncher(getCurrentExceptionMessage(false));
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
        /// `--daemon` changes the current directory, so resolve the relative file paths from the command line
        /// against the directory the server was started from before the `chdir` below. The command line
        /// arguments sit in a read-only layer, so the resolved paths go into a layer above it. An empty value
        /// is not a path: it disables the `logger.log` and `logger.errorlog` file channels, so leave it alone.
        Poco::AutoPtr<Poco::Util::MapConfiguration> absolute_paths = new Poco::Util::MapConfiguration;
        for (const auto * key : {"config-file", "pid", "logger.log", "logger.errorlog", "logger.stderr", "logger.stdout"})
        {
            if (config().has(key))
            {
                std::string value = config().getString(key);
                if (!value.empty() && !fs::path(value).is_absolute())
                {
                    absolute_paths->setString(key, (fs::path(original_working_directory) / value).string());
                }
            }
        }
        config().add(absolute_paths, PRIO_APPLICATION - 101);

        /** When creating pid file and looking for config, will search for paths relative to the working path of the program when started.
          */
        changeDirectory(pathToGenericString(pathFromString(config().getString("application.path")).replace_filename("")));
    }

    loadConfiguration();

<<<<<<< HEAD
#if USE_JEMALLOC
    Jemalloc::setup(
        config().getBool(Jemalloc::config_enable_global_profiler, Jemalloc::default_enable_global_profiler),
        config().getBool(Jemalloc::config_enable_background_threads, Jemalloc::default_enable_background_threads),
        config().getUInt64(Jemalloc::config_max_background_threads_num, Jemalloc::default_max_background_threads_num),
        config().getBool(Jemalloc::config_collect_global_profile_samples_in_trace_log, Jemalloc::default_collect_global_profile_samples_in_trace_log),
        config().getUInt64(Jemalloc::config_profiler_sampling_rate, Jemalloc::default_profiler_sampling_rate));
||||||| e5b52dca7f9
#if defined(__ELF__) && !defined(OS_FREEBSD) && WITH_COVERAGE_DEPTH
    /// As early as possible, so that the coverage of the startup (and of its failure) is attributed too.
    initCoverageFromEnvironment(config().getString("logger.log", ""));
#endif

#if USE_JEMALLOC
    Jemalloc::setup(
        config().getBool(Jemalloc::config_enable_global_profiler, Jemalloc::default_enable_global_profiler),
        config().getBool(Jemalloc::config_enable_background_threads, Jemalloc::default_enable_background_threads),
        config().getUInt64(Jemalloc::config_max_background_threads_num, Jemalloc::default_max_background_threads_num),
        config().getBool(Jemalloc::config_collect_global_profile_samples_in_trace_log, Jemalloc::default_collect_global_profile_samples_in_trace_log),
        config().getUInt64(Jemalloc::config_profiler_sampling_rate, Jemalloc::default_profiler_sampling_rate));
#endif

=======
#if defined(__ELF__) && !defined(OS_FREEBSD) && WITH_COVERAGE_DEPTH
    /// As early as possible, so that the coverage of the startup (and of its failure) is attributed too.
    initCoverageFromEnvironment(config().getString("logger.log", ""));
>>>>>>> upstream/master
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
        std::string config_timezone = config().getString("timezone");

        /// The setting can hold an alias of a time zone: an abbreviation like `PST` or an offset from UTC
        /// like `+03:00`. The environment gets the canonical name instead. `DateLUT` reads the name of
        /// the host's time zone from `TZ` and takes only a canonical name from there, because a text
        /// like `UTC+3` in `TZ` is a POSIX specification, which counts the offset in the opposite
        /// direction. A name that is not supported is left as it is, and `DateLUT` reports it.
        if (std::string canonical_name = DateLUTImpl::normalizeTimeZoneName(config_timezone); !canonical_name.empty())
            config_timezone = std::move(canonical_name);

        if (0 != setenv("TZ", config_timezone.data(), 1)) // NOLINT(concurrency-mt-unsafe) // ok if not called concurrently with other setenv/getenv
            throw Poco::Exception("Cannot setenv TZ variable");

        tzset();
        DateLUT::setDefaultTimezone(config_timezone);
    }

    std::string log_path = config().getString("logger.log", "");
    if (!log_path.empty())
        log_path = pathToGenericString(pathFromString(log_path).replace_filename(""));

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
        if (!makeFileWritable(stderr_path))
            throw Poco::OpenFileException("File " + stderr_path + " (logger.stderr) is not writable");

        /// With `--daemon`, to show an error in the rest of the initialization to the user.
        preserveStderrForDaemonLauncher();

        /// musl defines `stderr` and `stdout` as recursive macros `(stderr)` / `(stdout)`,
        /// which trigger `-Wdisabled-macro-expansion` when used as function arguments.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        if (!reopenToAppend(stderr, stderr_path))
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
        if (!reopenToAppend(stdout, stdout_path))
            throw Poco::OpenFileException("Cannot attach stdout to " + stdout_path);
#pragma clang diagnostic pop
    }

    /// Change path for logging.
    if (!log_path.empty())
    {
        std::string path = createDirectory(log_path);
        if (is_daemon)
            changeDirectory(path);
    }
    else if (is_daemon)
    {
#if defined(OS_WINDOWS)
        /// There is no `/tmp` there: the directory for temporary files is per user.
        changeDirectory(pathToGenericString(fs::temp_directory_path()));
#else
        changeDirectory("/tmp");
#endif
    }

    /// sensitive data masking rules are not used here
    buildLoggers(config(), logger(), self.commandName());

    /// After initialized loggers but before initialized signal handling.
    if (should_setup_watchdog)
        setupWatchdog();

    /// Create pid file. With the filesystem isolation, the supervisor outside of it has created it, with its own PID,
    /// and it sends the signals it gets to this process from now on.
    const auto filesystem_isolation = getFilesystemIsolationStatus();
    if (filesystem_isolation && filesystem_isolation->created_pid_namespace)
        registerFilesystemIsolationServingProcess();
    else if (config().has("pid"))
        pid_file.emplace(config().getString("pid"), StatusFile::write_pid);

#if !defined(OS_WINDOWS)
    /// Windows writes no core dump into the working directory: what it has instead are the minidumps of
    /// Windows Error Reporting, and their directory is a setting of the system. So the working directory
    /// of a daemon stays the one that it has changed to above there: the directory of its log.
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
#endif

    initializeTerminationAndSignalProcessing();
    logRevision();

    for (const auto & key : getMultipleKeysFromConfig(config(), "", "graphite"))
    {
        graphite_writers.emplace(key, std::make_unique<GraphiteWriter>(key));
    }

    /// With `--daemon`, the process that was started waits until here, and shows what the daemon writes to stdout and
    /// stderr until then, so that an error in the configuration, or a log or pid file that cannot be opened, is seen.
    /// After that, the errors go to the logs.
    detachFromDaemonLauncher(true);
}


extern const char * GIT_HASH;

void BaseDaemon::initializeTerminationAndSignalProcessing()
{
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

#if defined(OS_WINDOWS)
    /// Only the requests to terminate are handled, see `requestTermination`. A fault is reported by Structured
    /// Exception Handling there, and nothing is set up for it: the process ends the way the system ends it.
    {
        std::lock_guard lock(termination_request_mutex);
        termination_request_daemon = this;
        termination_requests = 0;
        termination_finished = false;
    }
    if (!SetConsoleCtrlHandler(consoleControlHandler, 1))
        throw Exception(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set the console control handler, error code: {}", GetLastError());
    if (SIG_ERR == signal(SIGTERM, terminateSignalHandler))
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set the handler of SIGTERM");
#else
    /// We want to avoid SIGPIPE when working with sockets and pipes, and just handle return value/errno instead.
    blockSignals({SIGPIPE});

    /// Setup signal handlers.
    HandledSignals::instance().setupTerminateHandler();
    HandledSignals::instance().setupCommonDeadlySignalHandlers();
    HandledSignals::instance().setupCommonTerminateRequestSignalHandlers();
    HandledSignals::instance().addSignalHandler({SIGHUP}, closeLogsSignalHandler, true);
    HandledSignals::instance().addSignalHandler({SIGCHLD}, childSignalHandler, true);
#endif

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
}

void BaseDaemon::startSignalListener()
{
#if defined(OS_HAS_SIGNAL_HANDLERS)
    /// The signal listener thread only drains the signal pipe; it must never run a signal handler itself.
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
    /// NOTE: as we already process signals via pipe, we don't have to block them with sigprocmask in threads
    signal_listener->waitForTerminationRequest();
#elif defined(OS_WINDOWS)
    std::unique_lock lock(termination_request_mutex);
    termination_request_cv.wait(lock, [] { return termination_requests > 0; });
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
            logger().information("Forked a child process to watch");
#if defined(OS_LINUX)
            if (0 != prctl(PR_SET_PDEATHSIG, SIGKILL))
                logger().warning("Cannot do prctl to ask termination with parent.");
#endif

            {
                notify_sync.close(Poco::Pipe::CLOSE_WRITE);
                /// Read from the pipe will block until the pipe is closed.
                /// This way we synchronize with the parent process.
                char buf[1];
                if (0 != notify_sync.readBytes(buf, sizeof(buf)))
                    throw Poco::Exception("Unexpected result while waiting for watchdog synchronization pipe to close.");
            }

            return;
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
