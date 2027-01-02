/// `ShellCommand` runs a child process and talks to it over pipes. Every part of that is a
/// distinct POSIX call here - `vfork`, `execvp`, `pipe` per stream, `wait4` for the exit status
/// and the child's resource usage, a signal to terminate - and Windows has no counterpart to any
/// of them individually: it has `CreateProcess`, which subsumes the lot and takes a command line
/// rather than an `argv`, plus anonymous pipe handles that are inherited rather than `dup2`-ed.
/// So this is a rewrite rather than a port, and nothing `clickhouse-client` or `clickhouse-local`
/// needs on Windows yet depends on it - the executable table function, executable dictionaries
/// and UDFs are server-side, and the client's pager is a Unix convention. Until it is written,
/// the entry points say so rather than silently doing nothing.
#if defined(OS_WINDOWS)

#include <Common/Exception.h>
#include <Common/ShellCommand.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

ShellCommand::~ShellCommand() = default;

std::unique_ptr<ShellCommand> ShellCommand::execute(const ShellCommand::Config & config)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows (command: {})", config.command);
}

std::unique_ptr<ShellCommand> ShellCommand::executeDirect(const ShellCommand::Config & config)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows (command: {})", config.command);
}

/// Unreachable: no `ShellCommand` can be constructed on Windows. Defined because the class is
/// used across translation units and every non-inline member has to resolve at link time.
void ShellCommand::wait()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows");
}

int ShellCommand::tryWait()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows");
}

bool ShellCommand::waitIfProccesTerminated()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows");
}

bool ShellCommand::tryWaitWithoutStatusCheck()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Running external commands is not implemented on Windows");
}

bool ShellCommand::wasChildResourceUsageCaptured() const noexcept
{
    return false;
}

UInt64 ShellCommand::getChildUserTimeMicroseconds() const noexcept
{
    return 0;
}

UInt64 ShellCommand::getChildSystemTimeMicroseconds() const noexcept
{
    return 0;
}

}

#else

/// `wait4` is declared under `_DEFAULT_SOURCE` on Linux glibc, which the
/// `-std=c++23` strict mode otherwise hides. Define it before the first system
/// header that guards it. It is a libc feature-test macro, hence the reserved
/// name; suppress the diagnostics that would otherwise reject our own define.
#if defined(OS_LINUX) && !defined(_DEFAULT_SOURCE)
#   pragma clang diagnostic push
#   pragma clang diagnostic ignored "-Wreserved-macro-identifier"
#   pragma clang diagnostic ignored "-Wunused-macros"
#   define _DEFAULT_SOURCE // NOLINT(bugprone-reserved-identifier,cert-dcl37-c,cert-dcl51-cpp)
#   pragma clang diagnostic pop
#endif

#include <fcntl.h>
#if !defined(OS_WINDOWS)
#include <sys/resource.h>
#include <sys/syscall.h>
#endif
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(OS_DARWIN)
#    include <spawn.h>
#    include <base/scope_guard.h>
extern char ** environ;
#endif

#include <algorithm>
#include <csignal>
#include <limits>

#include <base/sleep.h>
#include <Common/logger_useful.h>
#include <base/errnoToString.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/ShellCommand.h>
#include <Common/UDFProcessRegistry.h>
#include <Common/PipeFDs.h>
#include <Common/KernelFileDescriptor.h>
#include <IO/WriteHelpers.h>
#include <IO/Operators.h>
#include <Common/waitForPid.h>
#include <Common/Stopwatch.h>


#if !defined(OS_DARWIN)
namespace
{
    /// What the child writes to the parent if it cannot run the program.
    struct ChildFailure
    {
        int fd; /// The descriptor that `dup2` could not set up, or one of the negative `CHILD_FAILURE_*` values below.
        int error;
    };

    /// The values of `ChildFailure::fd` for the failures that are not about a descriptor.
    constexpr int CHILD_FAILURE_EXEC = -1;
    constexpr int CHILD_FAILURE_CLOSE_DESCRIPTORS = -2;
    constexpr int CHILD_FAILURE_SET_PROCESS_GROUP = -3;

    /// Called in the child after `vfork`, so only async-signal-safe functions.
    [[noreturn]] void reportChildFailure(int pipe_fd, int fd)
    {
        ChildFailure failure{fd, errno};
        while (-1 == ::write(pipe_fd, &failure, sizeof(failure)) && errno == EINTR) {}
        _exit(127);
    }

    /// Closes every descriptor from @p first on, except @p keep (which must not be less than @p first).
    /// Called in the child after `vfork`, so it uses only system calls.
    int closeDescriptorsExcept(int first, int keep)
    {
#if defined(OS_LINUX)
#if !defined(SYS_close_range)
#define SYS_close_range 436
#endif
        if ((keep == first || 0 == syscall(SYS_close_range, first, keep - 1, 0))
            && 0 == syscall(SYS_close_range, keep + 1, ~0U, 0))
            return 0;
        if (errno != ENOSYS)
            return -1;
#endif
        /// Kernels without `close_range` (Linux before 5.9).
        rlimit limit{};
        if (0 != getrlimit(RLIMIT_NOFILE, &limit))
            return -1;
        const rlim_t end = std::min<rlim_t>(limit.rlim_cur, 1 << 20);
        /// Most of the descriptors are not open, so the errors are expected.
        for (rlim_t fd = first; fd < end; ++fd)
            if (static_cast<int>(fd) != keep)
                [[maybe_unused]] int err = close(static_cast<int>(fd));
        return 0;
    }

}
#endif

namespace ProfileEvents
{
    extern const Event ExecuteShellCommand;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_FORK;
    extern const int CANNOT_WAITPID;
    extern const int CHILD_WAS_NOT_EXITED_NORMALLY;
    extern const int CANNOT_CREATE_CHILD_PROCESS;
    extern const int CANNOT_FCNTL;
    extern const int BAD_ARGUMENTS;
}

ShellCommand::ShellCommand(int & in_fd_, int & out_fd_, int & err_fd_, const ShellCommand::Config & config_)
    : in(in_fd_)
    , out(out_fd_)
    , err(err_fd_)
    , config(config_)
{
}

LoggerPtr ShellCommand::getLogger()
{
    return ::getLogger("ShellCommand");
}

UInt64 ShellCommand::remainingTerminationTimeoutMs()
{
    const UInt64 now_ns = clock_gettime_ns();

    /// Arm the shared deadline once, on the first waiter (cleanup, or the destructor when
    /// cleanup never ran). Every later waiter subtracts the time already spent so both the
    /// cleanup poll and the destructor wait draw from one `command_termination_timeout`.
    if (termination_deadline_ns == 0)
        termination_deadline_ns
            = now_ns + config.terminate_in_destructor_strategy.wait_for_normal_exit_before_termination_seconds * 1000000000ULL;

    if (now_ns >= termination_deadline_ns)
        return 0;

    return (termination_deadline_ns - now_ns) / 1000000ULL;
}

ShellCommand::~ShellCommand()
{
    if (pid == -1)
        return;

    if (do_not_terminate)
        return;

    if (wait_called)
        return;

    if (config.terminate_in_destructor_strategy.terminate_in_destructor)
    {
        /// Draw from the shared deadline: the cleanup-side wait may have already spent
        /// most of `command_termination_timeout`, so this wait gets only what remains and
        /// the configured grace period is honored once, not doubled. `waitForPid` is
        /// second-granular, so round the remainder up to keep at least one poll when any
        /// budget is left.
        size_t try_wait_timeout = (remainingTerminationTimeoutMs() + 999) / 1000;
        bool process_terminated_normally = tryWaitProcessWithTimeout(try_wait_timeout);

        if (process_terminated_normally)
            return;

        LOG_TRACE(getLogger(), "Will kill shell command pid {} with signal {}", pid, config.terminate_in_destructor_strategy.termination_signal);

        int retcode = kill(pid, config.terminate_in_destructor_strategy.termination_signal);
        if (retcode != 0)
            LOG_WARNING(getLogger(), "Cannot kill shell command pid {}, error: '{}'", pid, errnoToString());
    }
    else
    {
        try
        {
            tryWait();
        }
        catch (...)
        {
            tryLogCurrentException(getLogger());
        }
    }
}

bool ShellCommand::tryWaitProcessWithTimeout(size_t timeout_in_seconds)
{
    LOG_TRACE(getLogger(), "Try wait for shell command pid {} with timeout {} (seconds)", pid, timeout_in_seconds);

    wait_called = true;

    in.close();
    out.close();
    err.close();

    for (auto & [_, fd] : write_fds)
        fd.close();

    for (auto & [_, fd] : read_fds)
        fd.close();

    bool process_terminated_normally = waitForPid(pid, timeout_in_seconds);

    if (process_terminated_normally && config.register_in_udf_process_registry)
        UDFProcessRegistry::instance().removeIfGenerationMatches(pid, udf_registry_generation);

    return process_terminated_normally;
}

void ShellCommand::logCommand(const char * filename, char * const argv[])
{
    WriteBufferFromOwnString args;
    for (int i = 0; argv != nullptr && argv[i] != nullptr; ++i)
    {
        if (i > 0)
            args << ", ";

        /// NOTE: No escaping is performed.
        args << "'" << argv[i] << "'";
    }
    LOG_TRACE(ShellCommand::getLogger(), "Will start shell command '{}' with arguments {}", filename, args.str());
}

std::unique_ptr<ShellCommand> ShellCommand::executeImpl(
    const char * filename,
    char * const argv[],
    const Config & config)
{
    logCommand(filename, argv);
    ProfileEvents::increment(ProfileEvents::ExecuteShellCommand);
    chassert(!config.close_inherited_descriptors || (config.read_fds.empty() && config.write_fds.empty()));

    PipeFDs pipe_stdin;
    PipeFDs pipe_stdout;
    PipeFDs pipe_stderr;

    std::vector<std::unique_ptr<PipeFDs>> read_pipe_fds;
    std::vector<std::unique_ptr<PipeFDs>> write_pipe_fds;

    read_pipe_fds.reserve(config.read_fds.size());
    write_pipe_fds.reserve(config.write_fds.size());

    for (size_t i = 0; i < config.read_fds.size(); ++i)
        read_pipe_fds.emplace_back(std::make_unique<PipeFDs>());

    for (size_t i = 0; i < config.write_fds.size(); ++i)
        write_pipe_fds.emplace_back(std::make_unique<PipeFDs>());

    if (config.pipe_capacity)
    {
        if (config.pipe_capacity > static_cast<size_t>(std::numeric_limits<int>::max()))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Pipe capacity {} exceeds maximum supported value {}",
                config.pipe_capacity,
                std::numeric_limits<int>::max());

        int pipe_capacity = static_cast<int>(config.pipe_capacity);

        pipe_stdin.tryIncreaseSize(pipe_capacity);

        if (!config.pipe_stdin_only)
        {
            pipe_stdout.tryIncreaseSize(pipe_capacity);
            pipe_stderr.tryIncreaseSize(pipe_capacity);
        }

        for (const auto & fds : read_pipe_fds)
            fds->tryIncreaseSize(pipe_capacity);

        for (const auto & fds : write_pipe_fds)
            fds->tryIncreaseSize(pipe_capacity);
    }

    std::unique_ptr<ShellCommand> res(new ShellCommand(
        pipe_stdin.fds_rw[1],
        pipe_stdout.fds_rw[0],
        pipe_stderr.fds_rw[0],
        config));

    for (size_t i = 0; i < config.read_fds.size(); ++i)
    {
        auto & fds = *read_pipe_fds[i];
        auto fd = config.read_fds[i];
        res->read_fds.emplace(fd, fds.fds_rw[0]);
    }

    for (size_t i = 0; i < config.write_fds.size(); ++i)
    {
        auto & fds = *write_pipe_fds[i];
        auto fd = config.write_fds[i];
        res->write_fds.emplace(fd, fds.fds_rw[1]);
    }

#if defined(OS_DARWIN)
    /// macOS has no `SOCK_CLOEXEC`, so another thread may hold a descriptor whose `FD_CLOEXEC` is not set yet.
    /// `POSIX_SPAWN_CLOEXEC_DEFAULT` closes in the child every descriptor the file actions do not set up.
    auto check_spawn_setup = [&](int error)
    {
        if (error)
            ErrnoException::throwWithErrno(
                ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, error, "Cannot set up child process for {}", filename);
    };

    posix_spawn_file_actions_t file_actions;
    check_spawn_setup(posix_spawn_file_actions_init(&file_actions));
    SCOPE_EXIT({ posix_spawn_file_actions_destroy(&file_actions); });

    posix_spawnattr_t attributes;
    check_spawn_setup(posix_spawnattr_init(&attributes));
    SCOPE_EXIT({ posix_spawnattr_destroy(&attributes); });

    check_spawn_setup(posix_spawn_file_actions_adddup2(&file_actions, pipe_stdin.fds_rw[0], STDIN_FILENO));
    if (!config.pipe_stdin_only)
    {
        check_spawn_setup(posix_spawn_file_actions_adddup2(&file_actions, pipe_stdout.fds_rw[1], STDOUT_FILENO));
        check_spawn_setup(posix_spawn_file_actions_adddup2(&file_actions, pipe_stderr.fds_rw[1], STDERR_FILENO));
    }
    else
    {
        for (int fd : {STDOUT_FILENO, STDERR_FILENO})
        {
            if (fcntl(fd, F_GETFD) != -1)
                check_spawn_setup(posix_spawn_file_actions_addinherit_np(&file_actions, fd));
        }
    }

    for (size_t i = 0; i < config.read_fds.size(); ++i)
        check_spawn_setup(posix_spawn_file_actions_adddup2(&file_actions, read_pipe_fds[i]->fds_rw[1], config.read_fds[i]));

    for (size_t i = 0; i < config.write_fds.size(); ++i)
        check_spawn_setup(posix_spawn_file_actions_adddup2(&file_actions, write_pipe_fds[i]->fds_rw[0], config.write_fds[i]));

    /// The signal mask may be non-empty, and the child might not expect it.
    sigset_t empty_mask;
    sigemptyset(&empty_mask);
    check_spawn_setup(posix_spawnattr_setsigmask(&attributes, &empty_mask));

    /// `POSIX_SPAWN_CLOEXEC_DEFAULT` already gives `close_inherited_descriptors`.
    int spawn_flags = POSIX_SPAWN_CLOEXEC_DEFAULT | POSIX_SPAWN_SETSIGMASK;
    if (config.new_process_group)
    {
        /// Process group 0 means a new group with the ID equal to the pid of the child.
        check_spawn_setup(posix_spawnattr_setpgroup(&attributes, 0));
        spawn_flags |= POSIX_SPAWN_SETPGROUP;
    }
    check_spawn_setup(posix_spawnattr_setflags(&attributes, static_cast<short>(spawn_flags)));

    pid_t pid = -1;
    if (int error = posix_spawn(&pid, filename, &file_actions, &attributes, argv, environ))
        ErrnoException::throwWithErrno(ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, error, "Cannot execute {}", filename);

    res->pid = pid;
#else
    /// The child reports through this pipe why it could not run the program; no `dup2` in the child may replace its write end.
    PipeFDs pipe_child_failure;
    int lowest_fd = STDERR_FILENO + 1;
    for (int fd : config.read_fds)
        lowest_fd = std::max(lowest_fd, fd + 1);
    for (int fd : config.write_fds)
        lowest_fd = std::max(lowest_fd, fd + 1);
    /// `lowest_fd` and the minimum of `F_DUPFD_CLOEXEC` are kernel descriptors, see `KernelFileDescriptor.h`.
    if (toKernelFileDescriptor(pipe_child_failure.fds_rw[1]) < lowest_fd)
    {
        int fd = fcntl(pipe_child_failure.fds_rw[1], F_DUPFD_CLOEXEC, lowest_fd);
        if (fd == -1)
            throw ErrnoException(ErrorCodes::CANNOT_FCNTL, "Cannot duplicate a file descriptor");
        [[maybe_unused]] int err = ::close(pipe_child_failure.fds_rw[1]);
        pipe_child_failure.fds_rw[1] = fd;
    }

    pid_t pid = vfork(); // NOLINT(bugprone-unsafe-functions,cert-msc24-c,cert-msc33-c,clang-analyzer-security.insecureAPI.vfork)

    if (pid == -1)
        throw ErrnoException(ErrorCodes::CANNOT_FORK, "Cannot vfork");

    /// The child only calls async-signal-safe functions before `exec`.
    // NOLINTBEGIN(clang-analyzer-unix.Vfork)
    if (0 == pid)
    {
        /// We are in the freshly created process.

        /// Why `_exit` and not `exit`? Because `exit` calls `atexit` and destructors of thread local storage.
        /// And there is a lot of garbage (including, for example, mutex is blocked). And this can not be done after `vfork` - deadlock happens.

        /// Replace the file descriptors with the ends of our pipes.
        if (STDIN_FILENO != dup2(pipe_stdin.fds_rw[0], STDIN_FILENO))
            reportChildFailure(pipe_child_failure.fds_rw[1], STDIN_FILENO);

        if (!config.pipe_stdin_only)
        {
            if (STDOUT_FILENO != dup2(pipe_stdout.fds_rw[1], STDOUT_FILENO))
                reportChildFailure(pipe_child_failure.fds_rw[1], STDOUT_FILENO);

            if (STDERR_FILENO != dup2(pipe_stderr.fds_rw[1], STDERR_FILENO))
                reportChildFailure(pipe_child_failure.fds_rw[1], STDERR_FILENO);
        }

        /// The numbers in `read_fds` and `write_fds` are descriptors of the command, which are kernel descriptors.
        for (size_t i = 0; i < config.read_fds.size(); ++i)
        {
            auto & fds = *read_pipe_fds[i];
            int fd = fromKernelFileDescriptor(config.read_fds[i]);

            /// Report the descriptor of the command, which is what the caller passed in `read_fds`.
            if (fd < 0)
            {
                errno = EBADF;
                reportChildFailure(pipe_child_failure.fds_rw[1], config.read_fds[i]);
            }
            if (fd != dup2(fds.fds_rw[1], fd))
                reportChildFailure(pipe_child_failure.fds_rw[1], config.read_fds[i]);
        }

        for (size_t i = 0; i < config.write_fds.size(); ++i)
        {
            auto & fds = *write_pipe_fds[i];
            int fd = fromKernelFileDescriptor(config.write_fds[i]);

            /// Report the descriptor of the command, which is what the caller passed in `write_fds`.
            if (fd < 0)
            {
                errno = EBADF;
                reportChildFailure(pipe_child_failure.fds_rw[1], config.write_fds[i]);
            }
            if (fd != dup2(fds.fds_rw[0], fd))
                reportChildFailure(pipe_child_failure.fds_rw[1], config.write_fds[i]);
        }

        /// Keep the descriptor of the failure pipe: it is closed on exec anyway.
        if (config.close_inherited_descriptors
            && 0 != closeDescriptorsExcept(STDERR_FILENO + 1, pipe_child_failure.fds_rw[1]))
            reportChildFailure(pipe_child_failure.fds_rw[1], CHILD_FAILURE_CLOSE_DESCRIPTORS);

        if (config.new_process_group && 0 != setpgid(0, 0))
            reportChildFailure(pipe_child_failure.fds_rw[1], CHILD_FAILURE_SET_PROCESS_GROUP);

        // Reset the signal mask: it may be non-empty and will be inherited
        // by the child process, which might not expect this.
        sigset_t mask;
        sigemptyset(&mask);
        sigprocmask(0, nullptr, &mask); // NOLINT(concurrency-mt-unsafe)
        sigprocmask(SIG_UNBLOCK, &mask, nullptr); // NOLINT(concurrency-mt-unsafe)

        execv(filename, argv);
        /// If the process is running, then `execv` does not return here.

        reportChildFailure(pipe_child_failure.fds_rw[1], CHILD_FAILURE_EXEC);
    }
    // NOLINTEND(clang-analyzer-unix.Vfork)

    res->pid = pid;

    /// The write end is closed on exec, so the read returns 0 once the child is running the program.
    [[maybe_unused]] int err = ::close(pipe_child_failure.fds_rw[1]);
    pipe_child_failure.fds_rw[1] = -1;

    ChildFailure failure{};
    ssize_t bytes_read = 0;
    do
        bytes_read = ::read(pipe_child_failure.fds_rw[0], &failure, sizeof(failure));
    while (bytes_read == -1 && errno == EINTR);

    if (bytes_read == static_cast<ssize_t>(sizeof(failure)))
    {
        /// The child has exited without running the program: reap it so that the destructor does not wait for it.
        int status = 0;
        while (-1 == waitpid(pid, &status, 0) && errno == EINTR) {}
        res->pid = -1;

        if (failure.fd == CHILD_FAILURE_EXEC)
            ErrnoException::throwWithErrno(ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, failure.error, "Cannot execute {}", filename);
        if (failure.fd == CHILD_FAILURE_CLOSE_DESCRIPTORS)
            ErrnoException::throwWithErrno(
                ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, failure.error, "Cannot close inherited descriptors in child process");
        if (failure.fd == CHILD_FAILURE_SET_PROCESS_GROUP)
            ErrnoException::throwWithErrno(
                ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, failure.error, "Cannot put child process into a new process group");
        ErrnoException::throwWithErrno(
            ErrorCodes::CANNOT_CREATE_CHILD_PROCESS, failure.error, "Cannot set up file descriptor {} of child process", failure.fd);
    }
#endif

    if (config.register_in_udf_process_registry)
        res->udf_registry_generation = UDFProcessRegistry::instance().add(pid);

    LOG_TRACE(
        getLogger(),
        "Started shell command '{}' with pid {} and file descriptors: out {}, err {}",
        filename,
        pid,
        res->out.getFD(),
        res->err.getFD());

    return res;
}


std::unique_ptr<ShellCommand> ShellCommand::execute(const ShellCommand::Config & config)
{
    auto config_copy = config;
    config_copy.command = "/bin/sh";
    config_copy.arguments = {"-c", config.command};

    for (const auto & argument : config.arguments)
        config_copy.arguments.emplace_back(argument);

    return executeDirect(config_copy);
}


std::unique_ptr<ShellCommand> ShellCommand::executeDirect(const ShellCommand::Config & config)
{
    const auto & path = config.command;
    const auto & arguments = config.arguments;

    size_t argv_sum_size = path.size() + 1;
    for (const auto & arg : arguments)
        argv_sum_size += arg.size() + 1;

    std::vector<char *> argv(arguments.size() + 2);
    std::vector<char> argv_data(argv_sum_size);
    WriteBufferFromPointer writer(argv_data.data(), argv_sum_size);

    argv[0] = writer.position();
    writer.write(path.data(), path.size() + 1);

    for (size_t i = 0, size = arguments.size(); i < size; ++i)
    {
        argv[i + 1] = writer.position();
        writer.write(arguments[i].data(), arguments[i].size() + 1);
    }

    writer.finalize();

    argv[arguments.size() + 1] = nullptr;

    return executeImpl(path.data(), argv.data(), config);
}

struct ShellCommand::tryWaitResult
{
    bool is_process_terminated = false;
    int retcode = -1;
};

int ShellCommand::tryWait()
{
    return tryWaitImpl(true).retcode;
}

ShellCommand::tryWaitResult ShellCommand::tryWaitImpl(bool blocking, bool check_exit_status)
{
    LOG_TRACE(getLogger(), "Will wait for shell command pid {}", pid);

    ShellCommand::tryWaitResult result;

    int options = ((!blocking) ? WNOHANG : 0);
    int status = 0;
    int waitpid_retcode = -1;
    ::rusage local_rusage{};

    while (waitpid_retcode < 0)
    {
        /// Reap the child. With `Config::collect_resource_usage` (executable UDFs),
        /// use `wait4` to also collect the child's `rusage`: it is `waitpid` plus an
        /// `rusage` out-parameter and shares its pid/status/options/EINTR semantics.
        /// Without the flag, reap with plain `waitpid` and collect no usage.
        if (config.collect_resource_usage)
            waitpid_retcode = wait4(pid, &status, options, &local_rusage);
        else
            waitpid_retcode = waitpid(pid, &status, options);
        if (waitpid_retcode > 0)
        {
            /// A reaped pid may be reused immediately, so `wait_called` must be set the
            /// moment the child is reaped — before any operation that can throw — so the
            /// destructor never waits on or signals an unrelated process.
            wait_called = true;
            if (config.register_in_udf_process_registry)
                UDFProcessRegistry::instance().removeIfGenerationMatches(pid, udf_registry_generation);
            if (config.collect_resource_usage)
            {
                child_user_time_us = static_cast<UInt64>(local_rusage.ru_utime.tv_sec) * 1000000ULL
                    + static_cast<UInt64>(local_rusage.ru_utime.tv_usec);
                child_system_time_us = static_cast<UInt64>(local_rusage.ru_stime.tv_sec) * 1000000ULL
                    + static_cast<UInt64>(local_rusage.ru_stime.tv_usec);
                child_resource_usage_captured = true;
            }
            break;
        }
        if (!blocking && !waitpid_retcode)
        {
            result.is_process_terminated = false;
            return result;
        }
        if (errno != EINTR)
            throw ErrnoException(ErrorCodes::CANNOT_WAITPID, "Cannot waitpid");
    }

    LOG_TRACE(getLogger(), "Wait for shell command pid {} completed with status {}", pid, status);

    result.is_process_terminated = true;
    in.close();
    out.close();
    err.close();

    for (auto & [_, fd] : write_fds)
        fd.close();

    for (auto & [_, fd] : read_fds)
        fd.close();

    /// When `check_exit_status` is false the caller only wants the reaped `rusage`;
    /// skip decoding/validating the status so a non-zero or signalled child is not
    /// reported as an error.
    if (!check_exit_status)
        return result;

    if (WIFEXITED(status))
    {
        result.retcode = WEXITSTATUS(status);
        return result;
    }

    if (WIFSIGNALED(status))
        throw Exception(ErrorCodes::CHILD_WAS_NOT_EXITED_NORMALLY, "Child process was terminated by signal {}", toString(WTERMSIG(status)));

    if (WIFSTOPPED(status))
        throw Exception(ErrorCodes::CHILD_WAS_NOT_EXITED_NORMALLY, "Child process was stopped by signal {}", toString(WSTOPSIG(status)));

    throw Exception(ErrorCodes::CHILD_WAS_NOT_EXITED_NORMALLY, "Child process was not exited normally by unknown reason");
}


void ShellCommand::handleProcessRetcode(int retcode) const
{
    if (retcode != EXIT_SUCCESS)
        throw Exception(ErrorCodes::CHILD_WAS_NOT_EXITED_NORMALLY, "Child process was exited with return code {}", toString(retcode));
}

bool ShellCommand::waitIfProccesTerminated()
{
    auto proc_status = tryWaitImpl(false);
    if (proc_status.is_process_terminated)
    {
        handleProcessRetcode(proc_status.retcode);
    }
    return proc_status.is_process_terminated;
}


bool ShellCommand::tryWaitWithoutStatusCheck()
{
    /// A child that closed stdout but has only just called `_exit` is not yet a
    /// zombie, so a single `wait4(WNOHANG)` can miss it and lose its `rusage`. Poll
    /// until the shared termination deadline (`remainingTerminationTimeoutMs`), collecting the
    /// child's usage here via `wait4` instead of leaving it to the destructor's
    /// `waitForPid`, which collects none. The deadline is shared with the destructor,
    /// so a child that lingers past it is not double-charged: the destructor's own wait
    /// gets only the time remaining. A configured timeout of 0 means a single
    /// non-blocking attempt, so this never stalls a query beyond the configuration.
    static constexpr UInt64 poll_step_ms = 5;

    while (true)
    {
        if (tryWaitImpl(/*blocking=*/false, /*check_exit_status=*/false).is_process_terminated)
            return true;

        const UInt64 remaining_ms = remainingTerminationTimeoutMs();
        if (remaining_ms == 0)
            return false;

        sleepForMilliseconds(std::min(poll_step_ms, remaining_ms));
    }
}


void ShellCommand::wait()
{
    int retcode = tryWaitImpl(true).retcode;
    handleProcessRetcode(retcode);
}


bool ShellCommand::wasChildResourceUsageCaptured() const noexcept
{
    return child_resource_usage_captured;
}


UInt64 ShellCommand::getChildUserTimeMicroseconds() const noexcept
{
    return child_user_time_us;
}


UInt64 ShellCommand::getChildSystemTimeMicroseconds() const noexcept
{
    return child_system_time_us;
}


}


#endif
