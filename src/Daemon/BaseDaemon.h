#pragma once

#include <sys/types.h>
#include <unistd.h>
#include <memory>
#include <functional>
#include <optional>
#include <string_view>
#include <mutex>
#include <condition_variable>
#include <atomic>
#include <chrono>
#include <string>
#include <vector>
#include <Poco/Process.h>
#include <Poco/Thread.h>
#include <Poco/Util/Application.h>
#include <Poco/Util/ServerApplication.h>
#include <Poco/Net/SocketAddress.h>
#include <base/types.h>
#include <base/getThreadId.h>
#include <Daemon/GraphiteWriter.h>
#include <Common/Config/ConfigProcessor.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/StatusFile.h>
#include <Loggers/Loggers.h>

class SignalListener;


/// \brief Base class for applications that can run as daemons.
///
/// \code
/// # Some possible command line options:
/// #    --config-file, -C or --config - path to configuration file. By default - config.xml, config.yaml or config.yml in the current directory.
/// #    --log-file
/// #    --errorlog-file
/// #    --daemon - run as daemon; without this option, the program will be attached to the terminal and also output logs to stderr.
/// <daemon_name> --daemon --config-file=localfile.xml --log-file=log.log --errorlog-file=error.log
/// \endcode
///
/// You can configure different log options for different loggers used inside program
///  by providing subsections to "logger" in configuration file.
class BaseDaemon : public Poco::Util::ServerApplication, public Loggers
{
    friend class SignalListener;

public:
    static constexpr char DEFAULT_GRAPHITE_CONFIG_NAME[] = "graphite";

    BaseDaemon();
    ~BaseDaemon() override;

    /// Load configuration, prepare loggers, etc.
    void initialize(Poco::Util::Application &) override;

    /// Process command line parameters
    void defineOptions(Poco::Util::OptionSet & new_options) override;

    /// Graceful shutdown
    static void terminate();

    /// Forceful shutdown
    [[noreturn]] void kill();

    /// Cancellation request has been received.
    bool isCancelled() const
    {
        return is_cancelled;
    }

    static BaseDaemon & instance()
    {
        return dynamic_cast<BaseDaemon &>(Poco::Util::Application::instance());
    }

    /// return none if daemon doesn't exist, reference to the daemon otherwise
    static std::optional<std::reference_wrapper<BaseDaemon>> tryGetInstance() { return tryGetInstance<BaseDaemon>(); }

    /// Graphite metric name has components separated by dots.
    /// We used to have the following format: root_path.hostname_clickhouse_com.key
    /// root_path - one_min by default
    /// key - something that makes sense. Examples: "meminfo.cached" or "meminfo.free", "meminfo.total".
    template <class T>
    void writeToGraphite(const std::string & key, const T & value, const std::string & config_name = DEFAULT_GRAPHITE_CONFIG_NAME, time_t timestamp = 0, const std::string & custom_root_path = "")
    {
        auto *writer = getGraphiteWriter(config_name);
        if (writer)
            writer->write(key, value, timestamp, custom_root_path);
    }

    template <class T>
    void writeToGraphite(const GraphiteWriter::KeyValueVector<T> & key_vals, const std::string & config_name = DEFAULT_GRAPHITE_CONFIG_NAME, time_t timestamp = 0, const std::string & custom_root_path = "")
    {
        auto *writer = getGraphiteWriter(config_name);
        if (writer)
            writer->write(key_vals, timestamp, custom_root_path);
    }

    template <class T>
    void writeToGraphite(const GraphiteWriter::KeyValueVector<T> & key_vals, const std::chrono::system_clock::time_point & current_time, const std::string & custom_root_path)
    {
        auto *writer = getGraphiteWriter();
        if (writer)
            writer->write(key_vals, std::chrono::system_clock::to_time_t(current_time), custom_root_path);
    }

    GraphiteWriter * getGraphiteWriter(const std::string & config_name = DEFAULT_GRAPHITE_CONFIG_NAME)
    {
        if (graphite_writers.contains(config_name))
            return graphite_writers[config_name].get();
        return nullptr;
    }

    /// close all process FDs except
    /// 0-2 -- stdin, stdout, stderr
    /// also doesn't close global internal pipes for signal handling
    static void closeFDs();

    /// If this method is called after initialization and before run,
    /// will fork child process and setup watchdog that will print diagnostic info, if the child terminates.
    /// argv0 is needed to change process name (consequently, it is needed for scripts involving "pgrep", "pidof" to work correctly).
    void shouldSetupWatchdog(char * argv0_);

    /// Hash of the binary for integrity checks.
    String getStoredBinaryHash() const;

    /// The working directory at the time the daemon was started, before any chdir calls.
    const std::string & getOriginalWorkingDirectory() const { return original_working_directory; }

#if defined(OS_WINDOWS)
    /// Windows asks a process to terminate by calling a function on some thread, not by a signal (see
    /// `initializeTerminationAndSignalProcessing`), and this is what such a function calls. As with the signals of
    /// the other platforms, the first request makes `waitForTerminationRequest` return, and the second one exits
    /// at once, with the code `128 + sig`. Returns false if no daemon is there to terminate.
    static bool requestTermination(int sig, std::string_view description);
#endif

protected:
    void loadConfiguration();

    void initializeImpl(Poco::Util::Application & self);

    virtual void logRevision() const;

    void onTerminateRequestSignal();

    /// initialize termination process and signal handlers
    virtual void initializeTerminationAndSignalProcessing();

    /// Called by `initialize` once the configuration is loaded, before it starts any thread (only the background
    /// threads of jemalloc may exist, and `initialize` configures them right after), for what needs the process to
    /// have a single thread, such as entering new namespaces.
    virtual void beforeStartingThreads() {}

    /// Start the signal listener thread with the asynchronously delivered handled signals blocked in it.
    void startSignalListener();

    /// Ask the signal listener thread to stop and join it. The thread first drains every record already
    /// queued in the signal pipe (they are ordered before the stop request), so after this returns no
    /// queued signal work remains pending inside the thread. It can be started again with `startSignalListener`.
    void stopSignalListener();

    /// fork the main process and watch if it was killed
    /// Windows has no `fork`, and the watchdog is not implemented there.
    void setupWatchdog();

    void waitForTerminationRequest() override;

    template <class Daemon>
    static std::optional<std::reference_wrapper<Daemon>> tryGetInstance();

    virtual std::string getDefaultCorePath() const;

    /// The name of the configuration file to use when `--config-file` is not specified. The extension is
    /// only the preferred one: the file is looked up with every supported extension, see
    /// `getConfigPathForAnySupportedFormat`.
    virtual std::string getDefaultConfigFileName() const;

    /// The command line that `initialize` imports into the highest-priority configuration layer with
    /// `argsToConfig`. By default it is `argv` as is; a daemon whose options can take values that
    /// `argsToConfig` would misparse (e.g. a value starting with `-` given as a separate argument) can
    /// return a canonicalized form instead.
    virtual ArgVec getCommandLineForConfig();

    std::optional<DB::StatusFile> pid_file;

    std::atomic_bool is_cancelled{false};

    bool log_to_console = false;

    /// A thread that acts on HUP and USR1 signal (close logs).
#if !defined(OS_WINDOWS)
    /// `SignalListener` is declared only where signals are: it is the thread that drains the
    /// handler's self-pipe. A `unique_ptr` to it needs the complete type at the destructor.
    Poco::Thread signal_listener_thread;
    /// `Poco::Thread::isRunning` becomes false before `join` and therefore cannot tell whether its
    /// native thread handle has already been joined.
    bool signal_listener_thread_started = false;
    std::unique_ptr<SignalListener> signal_listener;
#endif

    DB::MapWithMemoryTracking<std::string, std::unique_ptr<GraphiteWriter>> graphite_writers;

    std::string config_path;
    DB::ConfigProcessor::LoadedConfig loaded_config;

    /// The working directory at the time the daemon object was constructed,
    /// before Poco's beDaemon/chdir or any other directory changes.
    /// Used to resolve relative config paths correctly.
    std::string original_working_directory;

    String build_id;
    String stored_binary_hash;

    bool should_setup_watchdog = false;
    char * argv0 = nullptr;
};


template <class Daemon>
std::optional<std::reference_wrapper<Daemon>> BaseDaemon::tryGetInstance()
{
    Daemon * ptr = nullptr;
    try
    {
        ptr = dynamic_cast<Daemon *>(&Poco::Util::Application::instance());
    }
    catch (const Poco::NullPointerException &) /// NOLINT(bugprone-empty-catch)
    {
        /// if daemon doesn't exist than instance() throw NullPointerException
    }

    if (ptr)
        return std::optional<std::reference_wrapper<Daemon>>(*ptr);
    return {};
}

#if defined(OS_LINUX)
/// Sends notification (e.g. "server is ready") to systemd, analogous to sd_notify from libsystemd.
/// See https://www.freedesktop.org/software/systemd/man/sd_notify.html for more information on the supported notifications.
void systemdNotify(const std::string_view & command);
#endif
