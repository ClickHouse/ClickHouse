//
// ServerApplication.cpp
//
// Library: Util
// Package: Application
// Module:  ServerApplication
//
// Copyright (c) 2004-2006, Applied Informatics Software Engineering GmbH.
// and Contributors.
//
// SPDX-License-Identifier:	BSL-1.0
//


#include "Poco/Util/ServerApplication.h"
#include "Poco/Util/Option.h"
#include "Poco/Util/OptionSet.h"
#include "Poco/Util/OptionException.h"
#include "Poco/FileStream.h"
#include "Poco/Exception.h"
#include "Poco/Process.h"
#include "Poco/NamedEvent.h"
#include "Poco/NumberFormatter.h"
#include "Poco/Logger.h"
#include "Poco/String.h"
#if defined(POCO_OS_FAMILY_WINDOWS)
#include <Poco/UnWindows.h>
#include <fcntl.h>
#include <io.h>
#include <stdint.h>
#include <stdio.h>
#include <wchar.h>
#include <string>
#include <vector>
#endif
#if defined(POCO_OS_FAMILY_UNIX) && !defined(POCO_VXWORKS)
#include "Poco/TemporaryFile.h"
#include <stdlib.h>
#include <unistd.h>
#include <stdio.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <errno.h>
#include <fcntl.h>
#include <string.h>
#include <fstream>
#endif


using Poco::NumberFormatter;
using Poco::Exception;
using Poco::SystemException;


namespace Poco {
namespace Util {


#if defined(POCO_VXWORKS) || POCO_OS == POCO_OS_ANDROID
Poco::Event ServerApplication::_terminate;
#endif


ServerApplication::ServerApplication()
{
}


ServerApplication::~ServerApplication()
{
}


bool ServerApplication::isInteractive() const
{
	bool runsInBackground = config().getBool("application.runAsDaemon", false) || config().getBool("application.runAsService", false);
	return !runsInBackground;
}


int ServerApplication::run()
{
	return Application::run();
}


void ServerApplication::terminate()
{
#if   defined(POCO_VXWORKS) || POCO_OS == POCO_OS_ANDROID
	_terminate.set();
#else
	Poco::Process::requestTermination(Process::id());
#endif
}


#if   defined(POCO_OS_FAMILY_UNIX)


//
// Unix specific code
//
void ServerApplication::waitForTerminationRequest()
{
#if POCO_OS != POCO_OS_ANDROID
	sigset_t sset;
	sigemptyset(&sset);
	sigaddset(&sset, SIGINT);
	sigaddset(&sset, SIGQUIT);
	sigaddset(&sset, SIGTERM);
	sigprocmask(SIG_BLOCK, &sset, NULL);
	int sig;
	sigwait(&sset, &sig);
#else // POCO_OS != POCO_OS_ANDROID
	_terminate.wait();
#endif
}


int ServerApplication::run(int argc, char** argv)
{
	bool runAsDaemon = isDaemon(argc, argv);
	if (runAsDaemon)
	{
		beDaemon();
	}
	try
	{
		init(argc, argv);
		if (runAsDaemon)
		{
			int rc = chdir("/");
			if (rc != 0) return EXIT_OSERR;
		}
	}
	catch (Exception& exc)
	{
		logger().log(exc);
		return EXIT_CONFIG;
	}
	return run();
}


int ServerApplication::run(const std::vector<std::string>& args)
{
	bool runAsDaemon = false;
	for (std::vector<std::string>::const_iterator it = args.begin(); it != args.end(); ++it)
	{
		if (*it == "--daemon")
		{
			runAsDaemon = true;
			break;
		}
	}
	if (runAsDaemon)
	{
		beDaemon();
	}
	try
	{
		init(args);
		if (runAsDaemon)
		{
			int rc = chdir("/");
			if (rc != 0) return EXIT_OSERR;
		}
	}
	catch (Exception& exc)
	{
		logger().log(exc);
		return EXIT_CONFIG;
	}
	return run();
}


bool ServerApplication::isDaemon(int argc, char** argv)
{
	std::string option("--daemon");
	for (int i = 1; i < argc; ++i)
	{
		if (option == argv[i])
			return true;
	}
	return false;
}


namespace
{
	/// The state shared by beDaemon() and detachFromDaemonLauncher(), in the process of the daemon.
	struct DaemonLauncherState
	{
		/// The socket that the launcher waits on.
		int fd = -1;
		/// A copy of the original stderr, see preserveStderrForDaemonLauncher().
		int originalStderrFd = -1;
		bool detached = true;
		/// The original stdout and stderr, which are replaced by /dev/null when detaching.
		bool replaceStdout = false;
		bool replaceStderr = false;
		struct stat originalStdout{};
		struct stat originalStderr{};
	};

	DaemonLauncherState daemonLauncherState;

	/// A regular file is kept: it holds nothing of the caller, and the caller redirected the output there to read it.
	bool rememberOriginalStream(int fd, struct stat & original)
	{
		return fstat(fd, &original) == 0 && !S_ISREG(original.st_mode);
	}

	void replaceOriginalStreamByDevNull(int fd, const struct stat & original)
	{
		struct stat current;
		/// The stream was redirected (for example, to a log file) after the start: then it is not the one of the caller.
		if (fstat(fd, &current) != 0 || current.st_dev != original.st_dev || current.st_ino != original.st_ino)
			return;
		int nullFd = open("/dev/null", O_RDWR | O_CLOEXEC);
		if (nullFd < 0)
			throw SystemException("cannot open /dev/null");
		int rc = dup2(nullFd, fd);
		close(nullFd);
		if (rc < 0)
			throw SystemException("cannot attach the standard stream to /dev/null");
	}

	/// Makes sure that stdin, stdout and stderr are open, attaching the closed ones to /dev/null, so that no descriptor
	/// opened later (such as the socket that the launcher waits on) takes the number of a standard stream, and gets
	/// overwritten when that stream is redirected, or receives what is written to it.
	void openClosedStandardStreams()
	{
		for (int fd = STDIN_FILENO; fd <= STDERR_FILENO; ++fd)
		{
			if (fcntl(fd, F_GETFD) != -1 || errno != EBADF)
				continue;
			/// The lowest free descriptor: the closed streams with smaller numbers are already open.
			int nullFd = open("/dev/null", O_RDWR);
			if (nullFd < 0)
				throw SystemException("cannot open /dev/null");
			if (nullFd != fd)
			{
				int rc = dup2(nullFd, fd);
				close(nullFd);
				if (rc < 0)
					throw SystemException("cannot attach the standard stream to /dev/null");
			}
		}
	}

	void releaseStreams(DaemonLauncherState & state)
	{
		fflush(stdout);
		fflush(stderr);
		if (state.replaceStdout)
			replaceOriginalStreamByDevNull(STDOUT_FILENO, state.originalStdout);
		if (state.replaceStderr)
			replaceOriginalStreamByDevNull(STDERR_FILENO, state.originalStderr);
		if (state.originalStderrFd >= 0)
		{
			close(state.originalStderrFd);
			state.originalStderrFd = -1;
		}
	}

	/// The process that was started: waits until the daemon initializes, and exits with its status.
	[[noreturn]] void runDaemonLauncher(pid_t pid, int fd)
	{
		char byte = 0;
		ssize_t res;
		do
			res = read(fd, &byte, 1);
		while (res < 0 && errno == EINTR);
		/// Initialized.
		if (res == 1)
			_exit(Application::EXIT_OK);

		/// No process can tell anymore that the daemon has initialized: the daemon has exited before that.
		int status = 0;
		pid_t waited;
		do
			waited = waitpid(pid, &status, 0);
		while (waited < 0 && errno == EINTR);
		if (waited < 0)
		{
			fprintf(stderr, "Cannot wait for the daemon process %d: %s\n", static_cast<int>(pid), strerror(errno));
			_exit(Application::EXIT_OSERR);
		}
		if (WIFEXITED(status))
		{
			int code = WEXITSTATUS(status);
			if (code != 0)
				fprintf(stderr, "The daemon process exited with code %d before it finished initialization\n", code);
			_exit(code);
		}
		if (WIFSIGNALED(status))
		{
			int sig = WTERMSIG(status);
			fprintf(stderr, "The daemon process was terminated by signal %d (%s) before it finished initialization\n", sig, strsignal(sig));
			_exit(128 + sig);
		}
		_exit(Application::EXIT_SOFTWARE);
	}
}


void ServerApplication::beDaemon()
{
#if !defined(POCO_NO_FORK_EXEC)
	openClosedStandardStreams();

	/// A socket, not a pipe: a write to it can be done without SIGPIPE if the launcher has gone.
	int fds[2];
	if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0)
		throw SystemException("cannot create a socket pair for the daemon process");
	if (fcntl(fds[0], F_SETFD, FD_CLOEXEC) != 0 || fcntl(fds[1], F_SETFD, FD_CLOEXEC) != 0)
	{
		close(fds[0]);
		close(fds[1]);
		throw SystemException("cannot set FD_CLOEXEC on the socket pair for the daemon process");
	}
#if defined(SO_NOSIGPIPE)
	int noSigPipe = 1;
	if (setsockopt(fds[1], SOL_SOCKET, SO_NOSIGPIPE, &noSigPipe, sizeof(noSigPipe)) != 0)
	{
		close(fds[0]);
		close(fds[1]);
		throw SystemException("cannot set SO_NOSIGPIPE on the socket pair for the daemon process");
	}
#endif

	pid_t pid;
	if ((pid = fork()) < 0)
	{
		close(fds[0]);
		close(fds[1]);
		throw SystemException("cannot fork daemon process");
	}
	else if (pid != 0)
	{
		close(fds[1]);
		runDaemonLauncher(pid, fds[0]);
	}
	close(fds[0]);

	setsid();
	umask(027);

	// attach stdin to /dev/null instead of just closing it.
	// stdout and stderr stay attached to the ones of the launcher
	// until the initialization is done, so that the errors of the
	// startup are visible, and are attached to /dev/null after that,
	// see detachFromDaemonLauncher().
	FILE* fin  = freopen("/dev/null", "r+", stdin);
	if (!fin) throw Poco::OpenFileException("Cannot attach stdin to /dev/null");

	daemonLauncherState.fd = fds[1];
	daemonLauncherState.detached = false;
	daemonLauncherState.replaceStdout = rememberOriginalStream(STDOUT_FILENO, daemonLauncherState.originalStdout);
	daemonLauncherState.replaceStderr = rememberOriginalStream(STDERR_FILENO, daemonLauncherState.originalStderr);
#else
	throw Poco::NotImplementedException("platform does not allow fork/exec");
#endif
}


void ServerApplication::detachFromDaemonLauncher(bool initialized)
{
	DaemonLauncherState & state = daemonLauncherState;
	if (state.detached)
		return;
	state.detached = true;

	releaseStreams(state);

	if (state.fd >= 0)
	{
		if (initialized)
		{
			char byte = 0;
#if defined(MSG_NOSIGNAL)
			const int flags = MSG_NOSIGNAL;
#else
			const int flags = 0;
#endif
			ssize_t res;
			do
				res = send(state.fd, &byte, 1, flags);
			while (res < 0 && errno == EINTR);
			/// An error means that the launcher has gone (killed by the user), and nobody is waiting for it.
		}
		close(state.fd);
		state.fd = -1;
	}
}


void ServerApplication::releaseDaemonLauncherStreams()
{
	DaemonLauncherState & state = daemonLauncherState;
	if (state.detached)
		return;
	releaseStreams(state);
}


void ServerApplication::preserveStderrForDaemonLauncher()
{
	DaemonLauncherState & state = daemonLauncherState;
	if (state.detached || state.originalStderrFd >= 0)
		return;
	/// Not 0, 1 or 2, which are the standard streams.
	state.originalStderrFd = fcntl(STDERR_FILENO, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
	if (state.originalStderrFd < 0)
		throw SystemException("cannot duplicate stderr for the daemon launcher");
}


void ServerApplication::reportErrorToDaemonLauncher(const std::string & message)
{
	DaemonLauncherState & state = daemonLauncherState;
	if (state.detached || state.originalStderrFd < 0)
		return;
	struct stat current;
	/// stderr is still the original one, so the error is already shown there.
	if (fstat(STDERR_FILENO, &current) == 0 && current.st_dev == state.originalStderr.st_dev && current.st_ino == state.originalStderr.st_ino)
		return;
	std::string text = message + "\n";
	const char * data = text.data();
	size_t size = text.size();
	while (size > 0)
	{
		ssize_t res = write(state.originalStderrFd, data, size);
		if (res < 0 && errno == EINTR)
			continue;
		/// Nothing else can be done with an error while reporting an error.
		if (res <= 0)
			break;
		data += res;
		size -= static_cast<size_t>(res);
	}
}


int ServerApplication::getDaemonLauncherDescriptor()
{
	return daemonLauncherState.fd;
}


void ServerApplication::defineOptions(OptionSet& options)
{
	Application::defineOptions(options);

	options.addOption(
		Option("daemon", "", "Run application as a daemon.")
			.required(false)
			.repeatable(false)
			.callback(OptionCallback<ServerApplication>(this, &ServerApplication::handleDaemon)));

	options.addOption(
		Option("umask", "", "Set the daemon's umask (octal, e.g. 027).")
			.required(false)
			.repeatable(false)
			.argument("mask")
			.callback(OptionCallback<ServerApplication>(this, &ServerApplication::handleUMask)));

	options.addOption(
		Option("pidfile", "", "Write the process ID of the application to given file.")
			.required(false)
			.repeatable(false)
			.argument("path")
			.callback(OptionCallback<ServerApplication>(this, &ServerApplication::handlePidFile)));
}


void ServerApplication::handleDaemon(const std::string& name, const std::string& value)
{
	config().setBool("application.runAsDaemon", true);
}


void ServerApplication::handleUMask(const std::string& name, const std::string& value)
{
	int mask = 0;
	for (std::string::const_iterator it = value.begin(); it != value.end(); ++it)
	{
		mask *= 8;
		if (*it >= '0' && *it <= '7')
			mask += *it - '0';
		else
			throw Poco::InvalidArgumentException("umask contains non-octal characters", value);
	}
	umask(mask);
}


void ServerApplication::handlePidFile(const std::string& name, const std::string& value)
{
	Poco::FileOutputStream ostr(value);
	if (ostr.good())
		ostr << Poco::Process::id() << std::endl;
	else
		throw Poco::CreateFileException("Cannot write PID to file", value);
	Poco::TemporaryFile::registerForDeletion(value);
}


#elif defined(POCO_OS_FAMILY_WINDOWS)


//
// Windows specific code
//
// Upstream Poco can also install the application as a Windows service here, through `WinService`
// and `WinRegistryKey`. That layer was removed from this fork along with the rest of the Windows
// code, and nothing in ClickHouse runs as a service, so this is the plain console-application
// path: run as an ordinary program, and treat Ctrl+C or Ctrl+Break as the termination request that
// a signal would be on Unix.
//
// The --daemon option is the counterpart of the one on Unix. Windows has no fork(), so the
// process that was started (the launcher) starts the same program with the same command line
// again, and that second process is the daemon. As on Unix, the launcher waits until the daemon
// has initialized, while the daemon writes to the console and to the standard streams of the
// launcher, and then the daemon leaves them: see detachFromDaemonLauncher().
//

namespace
{
    BOOL WINAPI consoleCtrlHandler(DWORD)
    {
        /// Route Ctrl+C and Ctrl+Break through the same channel as `ServerApplication::terminate`
        /// and `Process::requestTermination`, so that all three wake `waitForTerminationRequest`.
        Poco::Util::ServerApplication::terminate();
        return 1;
    }

    /// How the daemon learns that it is the daemon: the launcher sets this variable for it, to the value of
    /// the handle of the event that the daemon signals when it has initialized. The daemon inherits the handle.
    const wchar_t * const daemonLauncherEventVariable = L"POCO_DAEMON_LAUNCHER_EVENT";

    /// The state shared by beDaemon() and detachFromDaemonLauncher(), in the process of the daemon.
    struct DaemonLauncherState
    {
        /// The event that the launcher waits on.
        HANDLE event = nullptr;
        /// A copy of the original stderr, see preserveStderrForDaemonLauncher().
        int originalStderrFd = -1;
        bool detached = true;
    };

    DaemonLauncherState daemonLauncherState;

    /// The descriptors of the standard streams in the C runtime. They are these numbers also when the process
    /// was started without a stream, when `_fileno` of it is not a descriptor.
    const int stdoutFd = 1;
    const int stderrFd = 2;

    /// (`Poco/UnWindows.h` undefines `TRUE` and `FALSE`, hence the bare 0 and 1.)

    /// PROC_THREAD_ATTRIBUTE_HANDLE_LIST. The macro of it expands to `TRUE` and `FALSE` as well.
    const DWORD_PTR procThreadAttributeHandleList = 0x00020002;

    bool isValidHandle(HANDLE handle)
    {
        return handle != nullptr && handle != INVALID_HANDLE_VALUE;
    }

    HANDLE handleOfDescriptor(int fd)
    {
        /// It is negative (and not always -1) if the process was started without this standard stream.
        intptr_t handle = _get_osfhandle(fd);
        return handle < 0 ? nullptr : reinterpret_cast<HANDLE>(handle);
    }

    /// A file on a disk, as opposed to a console or a pipe.
    bool isFile(HANDLE handle)
    {
        return isValidHandle(handle) && GetFileType(handle) == FILE_TYPE_DISK;
    }

    bool isSameFile(HANDLE left, HANDLE right)
    {
        BY_HANDLE_FILE_INFORMATION leftInfo;
        BY_HANDLE_FILE_INFORMATION rightInfo;
        return isFile(left) && isFile(right)
            && GetFileInformationByHandle(left, &leftInfo) && GetFileInformationByHandle(right, &rightInfo)
            && leftInfo.dwVolumeSerialNumber == rightInfo.dwVolumeSerialNumber
            && leftInfo.nFileIndexHigh == rightInfo.nFileIndexHigh
            && leftInfo.nFileIndexLow == rightInfo.nFileIndexLow;
    }

    /// Attaches a standard stream to NUL, unless it is a file. A file is kept: it holds nothing of the caller,
    /// and the output was redirected there to be read, either by the caller or by the application (to a log file).
    /// A console or a pipe is of the caller, which must not be held by a process that stays in the background.
    void replaceStreamByNul(int fd)
    {
        if (isFile(handleOfDescriptor(fd)))
            return;
        int nulFd = _open("NUL", _O_RDWR);
        if (nulFd < 0)
            throw SystemException("cannot open NUL");
        /// It also makes the handle of NUL the standard handle of the process.
        int rc = _dup2(nulFd, fd);
        _close(nulFd);
        if (rc != 0)
            throw SystemException("cannot attach the standard stream to NUL");
    }

    void releaseStreams(DaemonLauncherState & state)
    {
        fflush(stdout);
        fflush(stderr);
        replaceStreamByNul(stdoutFd);
        replaceStreamByNul(stderrFd);
        if (state.originalStderrFd >= 0)
        {
            _close(state.originalStderrFd);
            state.originalStderrFd = -1;
        }
    }

    /// A copy of the handle that a child process can inherit, or nullptr. The handle itself may be not inheritable.
    HANDLE makeInheritable(HANDLE handle)
    {
        HANDLE res = nullptr;
        if (!isValidHandle(handle)
            || !DuplicateHandle(GetCurrentProcess(), handle, GetCurrentProcess(), &res, 0, 1, DUPLICATE_SAME_ACCESS))
            return nullptr;
        return res;
    }

    std::wstring getModuleFileName()
    {
        std::wstring path(MAX_PATH, L'\0');
        while (true)
        {
            DWORD size = GetModuleFileNameW(nullptr, path.data(), static_cast<DWORD>(path.size()));
            if (size == 0)
                throw SystemException("cannot get the path of the executable");
            if (size < path.size())
            {
                path.resize(size);
                return path;
            }
            path.resize(path.size() * 2);
        }
    }

    /// Whether the job that this process is in lets a child process leave it. If this process is terminated
    /// together with its job (as the first run of a self-extracting executable is, and a step of a CI system),
    /// the daemon has to be out of the job to stay after the launcher.
    bool canBreakAwayFromJob()
    {
        JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits{};
        /// It fails if this process is not in a job, which is the usual case.
        return QueryInformationJobObject(nullptr, JobObjectExtendedLimitInformation, &limits, sizeof(limits), nullptr)
            && (limits.BasicLimitInformation.LimitFlags & JOB_OBJECT_LIMIT_BREAKAWAY_OK);
    }

    /// The process that was started: starts the daemon, waits until it initializes, and returns the exit code.
    int runDaemonLauncher()
    {
        SECURITY_ATTRIBUTES inheritable{};
        inheritable.nLength = sizeof(inheritable);
        inheritable.bInheritHandle = 1;

        /// Manual-reset, not signaled.
        HANDLE event = CreateEventW(&inheritable, 1, 0, nullptr);
        if (!event)
            throw SystemException("cannot create an event for the daemon process");

        auto openNul = [&]
        {
            HANDLE nul = CreateFileW(
                L"NUL", GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE, &inheritable, OPEN_EXISTING, 0, nullptr);
            if (!isValidHandle(nul))
                throw SystemException("cannot open NUL");
            return nul;
        };

        /// stdin of the daemon is NUL from the start. Its stdout and stderr are the ones of this process until
        /// the daemon has initialized, so that the errors of the startup are visible. If this process has none,
        /// they are NUL as well. Every stream has a handle of its own, because the daemon closes them one by one.
        HANDLE in = openNul();
        HANDLE out = makeInheritable(GetStdHandle(STD_OUTPUT_HANDLE));
        if (!out)
            out = openNul();
        HANDLE err = makeInheritable(GetStdHandle(STD_ERROR_HANDLE));
        if (!err)
            err = openNul();

        STARTUPINFOEXW startupInfo{};
        startupInfo.StartupInfo.cb = sizeof(startupInfo);
        startupInfo.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
        startupInfo.StartupInfo.hStdInput = in;
        startupInfo.StartupInfo.hStdOutput = out;
        startupInfo.StartupInfo.hStdError = err;

        /// The daemon inherits these handles and nothing else that this process happens to have.
        HANDLE handles[] = {event, in, out, err};

        SIZE_T attributesSize = 0;
        InitializeProcThreadAttributeList(nullptr, 1, 0, &attributesSize);
        std::vector<char> attributes(attributesSize);
        startupInfo.lpAttributeList = reinterpret_cast<LPPROC_THREAD_ATTRIBUTE_LIST>(attributes.data());
        if (!InitializeProcThreadAttributeList(startupInfo.lpAttributeList, 1, 0, &attributesSize)
            || !UpdateProcThreadAttribute(
                startupInfo.lpAttributeList, 0, procThreadAttributeHandleList,
                handles, sizeof(handles), nullptr, nullptr))
            throw SystemException("cannot make the list of handles for the daemon process");

        std::wstring path = getModuleFileName();
        /// CreateProcessW may modify the command line.
        std::wstring commandLine = GetCommandLineW();

        /// A new process group: Ctrl+C in the console of the launcher is not for the daemon.
        DWORD flags = CREATE_NEW_PROCESS_GROUP | EXTENDED_STARTUPINFO_PRESENT;
        if (canBreakAwayFromJob())
            flags |= CREATE_BREAKAWAY_FROM_JOB;
        /// The daemon is in the console of this process until it has initialized. If this process has no
        /// console, the daemon must not get a new one, which would be a window that appears for that time.
        if (GetConsoleCP() == 0)
            flags |= DETACHED_PROCESS;

        if (!SetEnvironmentVariableW(daemonLauncherEventVariable, std::to_wstring(reinterpret_cast<uintptr_t>(event)).c_str()))
            throw SystemException("cannot set an environment variable for the daemon process");

        PROCESS_INFORMATION process{};
        BOOL created = CreateProcessW(
            path.c_str(), commandLine.data(), nullptr, nullptr, 1, flags, nullptr, nullptr, &startupInfo.StartupInfo, &process);
        DWORD error = GetLastError();

        SetEnvironmentVariableW(daemonLauncherEventVariable, nullptr);
        DeleteProcThreadAttributeList(startupInfo.lpAttributeList);
        CloseHandle(in);
        CloseHandle(out);
        CloseHandle(err);

        if (!created)
        {
            CloseHandle(event);
            throw SystemException("cannot start the daemon process, error code: " + NumberFormatter::format(static_cast<unsigned>(error)));
        }
        CloseHandle(process.hThread);

        /// The first one that is signaled: if the daemon has initialized and exited right after, it has initialized.
        HANDLE objects[2] = {event, process.hProcess};
        DWORD waited = WaitForMultipleObjects(2, objects, 0, INFINITE);
        CloseHandle(event);

        int code = Application::EXIT_OK;
        if (waited == WAIT_OBJECT_0 + 1)
        {
            /// The daemon has exited before it finished initialization.
            DWORD exitCode = 0;
            if (!GetExitCodeProcess(process.hProcess, &exitCode))
            {
                fprintf(stderr, "Cannot get the exit code of the daemon process %lu\n", process.dwProcessId);
                code = Application::EXIT_OSERR;
            }
            else
            {
                if (exitCode != 0)
                    fprintf(stderr, "The daemon process exited with code %lu before it finished initialization\n", exitCode);
                code = static_cast<int>(exitCode);
            }
        }
        else if (waited != WAIT_OBJECT_0)
        {
            fprintf(stderr, "Cannot wait for the daemon process %lu, error code: %lu\n", process.dwProcessId, GetLastError());
            code = Application::EXIT_OSERR;
        }
        CloseHandle(process.hProcess);
        return code;
    }
}


void ServerApplication::waitForTerminationRequest()
{
    SetConsoleCtrlHandler(consoleCtrlHandler, 1);
    /// `Process::requestTermination` signals the named `POCOTRM<pid>` event, and that is the
    /// documented way to ask a `ServerApplication` to shut down - wait for exactly that object.
    Poco::NamedEvent termination_event(Poco::ProcessImpl::terminationEventName(Poco::Process::id()));
    termination_event.wait();
    SetConsoleCtrlHandler(consoleCtrlHandler, 0);
}


int ServerApplication::run(int argc, char** argv)
{
    bool runAsDaemon = isDaemon(argc, argv);
    if (runAsDaemon)
    {
        int exitCode = EXIT_OK;
        if (!beDaemon(exitCode))
            return exitCode;
    }
    try
    {
        init(argc, argv);
        if (runAsDaemon)
        {
            /// The root of the current drive, which is what the daemon on Unix changes to: the daemon
            /// does not keep the directory that it was started in. As on Unix, the application may
            /// change to a directory of its own when it initializes, which is after this.
            if (!SetCurrentDirectoryW(L"\\")) return EXIT_OSERR;
        }
    }
    catch (Exception& exc)
    {
        logger().log(exc);
        return EXIT_CONFIG;
    }
    return run();
}


int ServerApplication::run(const std::vector<std::string>& args)
{
    bool runAsDaemon = false;
    for (std::vector<std::string>::const_iterator it = args.begin(); it != args.end(); ++it)
    {
        if (*it == "--daemon")
        {
            runAsDaemon = true;
            break;
        }
    }
    if (runAsDaemon)
    {
        int exitCode = EXIT_OK;
        if (!beDaemon(exitCode))
            return exitCode;
    }
    try
    {
        init(args);
        if (runAsDaemon)
        {
            if (!SetCurrentDirectoryW(L"\\")) return EXIT_OSERR;
        }
    }
    catch (Exception& exc)
    {
        logger().log(exc);
        return EXIT_CONFIG;
    }
    return run();
}


bool ServerApplication::isDaemon(int argc, char** argv)
{
    std::string option("--daemon");
    for (int i = 1; i < argc; ++i)
    {
        if (option == argv[i])
            return true;
    }
    return false;
}


bool ServerApplication::beDaemon(int & launcherExitCode)
{
    wchar_t value[32];
    DWORD size = GetEnvironmentVariableW(daemonLauncherEventVariable, value, sizeof(value) / sizeof(value[0]));
    if (size == 0)
    {
        /// This process is the launcher.
        launcherExitCode = runDaemonLauncher();
        return false;
    }

    /// This process is the daemon. The variable is not for the processes that it starts.
    SetEnvironmentVariableW(daemonLauncherEventVariable, nullptr);

    wchar_t * end = nullptr;
    HANDLE event = size < sizeof(value) / sizeof(value[0])
        ? reinterpret_cast<HANDLE>(static_cast<uintptr_t>(wcstoull(value, &end, 10)))
        : nullptr;
    /// An event that is not signaled, which is what the launcher has created.
    if (!end || *end != L'\0' || !isValidHandle(event) || WaitForSingleObject(event, 0) != WAIT_TIMEOUT)
        throw SystemException("the environment variable POCO_DAEMON_LAUNCHER_EVENT is not the handle of an event of the daemon launcher");

    daemonLauncherState.event = event;
    daemonLauncherState.detached = false;
    return true;
}


void ServerApplication::detachFromDaemonLauncher(bool initialized)
{
    DaemonLauncherState & state = daemonLauncherState;
    if (state.detached)
        return;
    state.detached = true;

    releaseStreams(state);

    /// What setsid() is on Unix: after it, the console of the launcher can be closed, and its events
    /// (Ctrl+Break, the close of its window) are not for this process.
    FreeConsole();

    if (state.event)
    {
        if (initialized)
            SetEvent(state.event);
        CloseHandle(state.event);
        state.event = nullptr;
    }
}


void ServerApplication::preserveStderrForDaemonLauncher()
{
    DaemonLauncherState & state = daemonLauncherState;
    if (state.detached || state.originalStderrFd >= 0)
        return;
    state.originalStderrFd = _dup(stderrFd);
    if (state.originalStderrFd < 0)
        throw SystemException("cannot duplicate stderr for the daemon launcher");
}


void ServerApplication::reportErrorToDaemonLauncher(const std::string & message)
{
    DaemonLauncherState & state = daemonLauncherState;
    if (state.detached || state.originalStderrFd < 0)
        return;
    /// The application has redirected stderr to the same file as the original one, so the error is already there.
    if (isSameFile(handleOfDescriptor(state.originalStderrFd), handleOfDescriptor(stderrFd)))
        return;
    std::string text = message + "\n";
    const char * data = text.data();
    size_t size = text.size();
    while (size > 0)
    {
        int res = _write(state.originalStderrFd, data, static_cast<unsigned>(size));
        /// Nothing else can be done with an error while reporting an error.
        if (res <= 0)
            break;
        data += res;
        size -= static_cast<size_t>(res);
    }
}


void ServerApplication::defineOptions(OptionSet& options)
{
    Application::defineOptions(options);

    options.addOption(
        Option("daemon", "", "Run application as a daemon.")
            .required(false)
            .repeatable(false)
            .callback(OptionCallback<ServerApplication>(this, &ServerApplication::handleDaemon)));
}


void ServerApplication::handleDaemon(const std::string& name, const std::string& value)
{
    config().setBool("application.runAsDaemon", true);
}


#endif


} } // namespace Poco::Util
