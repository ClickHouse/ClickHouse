#include <Client/TerminalPrompts.h>

#include <Common/ErrnoException.h>
#include <Common/StringUtils.h>
#include <Common/TerminalSize.h>
#include <Common/UTF8Helpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteHelpers.h>

#include <Common/scope_guard_safe.h>
#include <fmt/format.h>

#include <base/clickhouseGetEnv.h>
#include <base/defines.h>
#include <readpassphrase/readpassphrase.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fcntl.h>

#if defined(OS_WINDOWS)
#include <io.h>
#include <Poco/UnWindows.h>
#else
#include <poll.h>
#include <termios.h>
#include <unistd.h>
#endif

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_OPEN_FILE;
extern const int CANNOT_POLL;
extern const int CANNOT_READ_FROM_FILE_DESCRIPTOR;
extern const int SYSTEM_ERROR;
}

namespace
{

/// A lone Esc and the first byte of the sequence that an arrow key sends are the same byte. The
/// bytes of a sequence arrive together, so an Esc that nothing follows for this long is the key.
constexpr int ESCAPE_SEQUENCE_TIMEOUT_MILLISECONDS = 100;
constexpr size_t MAX_ESCAPE_SEQUENCE_BYTES = 32;

constexpr size_t MAX_MENU_ROWS = 10;
constexpr size_t MAX_SEARCH_BYTES = 100;
constexpr size_t MAX_SECRET_BYTES = 4096;

/// The size that is assumed for a terminal that does not tell its size.
constexpr size_t DEFAULT_TERMINAL_COLUMNS = 80;
constexpr size_t DEFAULT_TERMINAL_ROWS = 24;

/// A terminal that knows these shows what is between them at once, without flickering: the menu
/// is erased and drawn anew at every key. Others ignore them.
constexpr std::string_view BEGIN_UPDATE = "\033[?2026h";
constexpr std::string_view END_UPDATE = "\033[?2026l";

constexpr std::string_view HIDE_CURSOR = "\033[?25l";
constexpr std::string_view SHOW_CURSOR = "\033[?25h";
constexpr std::string_view BOLD = "\033[1m";
constexpr std::string_view GRAY = "\033[90m";
constexpr std::string_view RESET = "\033[0m";

#if defined(OS_WINDOWS)

HANDLE toConsoleHandle(int fd)
{
    auto * handle = reinterpret_cast<HANDLE>(_get_osfhandle(fd));
    if (handle == INVALID_HANDLE_VALUE)
        throw Exception(ErrorCodes::SYSTEM_ERROR, "File descriptor {} is not a valid handle", fd);
    return handle;
}

/// The UTF-8 bytes of the characters that were taken from the console but not returned yet: a
/// console hands over UTF-16 characters, and a character can take several bytes.
thread_local String console_pending_bytes;
thread_local wchar_t console_high_surrogate = 0;

/// The counterpart of the POSIX `KeyByKeyMode` below for a Windows console. Without
/// `ENABLE_LINE_INPUT` and `ENABLE_ECHO_INPUT` the keys are passed on as they are pressed and are
/// not shown; without `ENABLE_PROCESSED_INPUT` Ctrl+C is a key like the others rather than a
/// console control event; with `ENABLE_VIRTUAL_TERMINAL_INPUT` the arrows and the other special
/// keys arrive as the same control sequences as from a POSIX terminal.
///
/// `Ctrl+Break` is always delivered as a console control event regardless of
/// `ENABLE_PROCESSED_INPUT`, and `ClientApplicationBase`'s `consoleControlHandler` may terminate the
/// process without unwinding `KeyByKeyMode`. A temporary control handler restores the original
/// console mode under `restore_console_lock` before declining the event (`0`, since
/// `Poco/UnWindows.h` undefines `FALSE`/`TRUE`).
SRWLOCK restore_console_lock = SRWLOCK_INIT;
HANDLE restore_console_handle = INVALID_HANDLE_VALUE;
DWORD restore_console_mode = 0;
bool restore_console_armed = false;
bool restore_console_interrupted = false;
bool restore_console_flush = false;

BOOL WINAPI restoreConsoleModeHandler(DWORD /*type*/)
{
    AcquireSRWLockExclusive(&restore_console_lock);
    if (restore_console_armed)
    {
        if (restore_console_flush)
            FlushConsoleInputBuffer(restore_console_handle);
        SetConsoleMode(restore_console_handle, restore_console_mode);
        restore_console_armed = false;
    }
    restore_console_interrupted = true;
    ReleaseSRWLockExclusive(&restore_console_lock);
    return 0;
}

class KeyByKeyMode
{
public:
    explicit KeyByKeyMode(int fd_, bool flush_on_restore_ = false)
        : fd(fd_)
        , flush_on_restore(flush_on_restore_)
        , handle(toConsoleHandle(fd_))
    {
        if (!GetConsoleMode(handle, &original))
            throw Exception(ErrorCodes::SYSTEM_ERROR, "Cannot get the mode of the console (GetConsoleMode)");

        const DWORD mode = (original & ~static_cast<DWORD>(ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT | ENABLE_PROCESSED_INPUT))
            | ENABLE_VIRTUAL_TERMINAL_INPUT;

        AcquireSRWLockExclusive(&restore_console_lock);
        restore_console_handle = handle;
        restore_console_mode = original;
        restore_console_armed = false;
        restore_console_interrupted = false;
        restore_console_flush = flush_on_restore;
        ReleaseSRWLockExclusive(&restore_console_lock);

        handler_registered = (SetConsoleCtrlHandler(restoreConsoleModeHandler, 1) != 0);

        const auto cleanup_handler = [&]
        {
            AcquireSRWLockExclusive(&restore_console_lock);
            if (restore_console_armed)
            {
                if (flush_on_restore)
                    FlushConsoleInputBuffer(handle);
                SetConsoleMode(handle, original);
                restore_console_armed = false;
            }
            restore_console_handle = INVALID_HANDLE_VALUE;
            restore_console_flush = false;
            ReleaseSRWLockExclusive(&restore_console_lock);
            if (handler_registered)
            {
                SetConsoleCtrlHandler(restoreConsoleModeHandler, 0);
                handler_registered = false;
            }
        };

        AcquireSRWLockExclusive(&restore_console_lock);
        const bool interrupted = restore_console_interrupted;
        if (!interrupted)
        {
            if (!SetConsoleMode(handle, mode))
            {
                restore_console_handle = INVALID_HANDLE_VALUE;
                restore_console_flush = false;
                ReleaseSRWLockExclusive(&restore_console_lock);
                if (handler_registered)
                    SetConsoleCtrlHandler(restoreConsoleModeHandler, 0);
                throw Exception(ErrorCodes::SYSTEM_ERROR, "Cannot change the mode of the console (SetConsoleMode)");
            }
            restore_console_armed = true;
        }
        ReleaseSRWLockExclusive(&restore_console_lock);

        /// What was typed before is discarded, and not taken for an answer.
        if (!FlushConsoleInputBuffer(handle))
        {
            cleanup_handler();
            throw Exception(ErrorCodes::SYSTEM_ERROR, "Cannot discard the input of the console (FlushConsoleInputBuffer)");
        }
        console_pending_bytes.clear();
        console_high_surrogate = 0;
    }

    ~KeyByKeyMode()
    {
        AcquireSRWLockExclusive(&restore_console_lock);
        if (restore_console_armed)
        {
            if (flush_on_restore)
                FlushConsoleInputBuffer(handle);
            /// A console that does not take back the mode it had is gone, and there is nobody to tell.
            SetConsoleMode(handle, original);
            restore_console_armed = false;
        }
        restore_console_handle = INVALID_HANDLE_VALUE;
        restore_console_flush = false;
        ReleaseSRWLockExclusive(&restore_console_lock);
        if (flush_on_restore)
        {
            console_pending_bytes.clear();
            console_high_surrogate = 0;
        }
        if (handler_registered)
            SetConsoleCtrlHandler(restoreConsoleModeHandler, 0);
    }

    KeyByKeyMode(const KeyByKeyMode &) = delete;
    KeyByKeyMode & operator=(const KeyByKeyMode &) = delete;

    [[nodiscard]] int getFd() const { return fd; }

private:
    const int fd;
    const bool flush_on_restore;
    HANDLE handle;
    DWORD original = 0;
    bool handler_registered = false;
};

#else

/// While it lives, the terminal passes the keys on as they are pressed and does not show them,
/// and the keys that send signals (Ctrl+C, Ctrl+Z) are keys like the others: a signal would end
/// the client with the terminal left in this mode.
///
/// Signals that terminate or hang up the process (`SIGHUP`, `SIGINT`, `SIGQUIT`, `SIGTERM`,
/// `SIGALRM`, `SIGPIPE`) are caught while this mode is active so that the terminal settings are
/// restored before the previous signal action (or default action) runs.
constexpr size_t RESTORE_SIGNAL_COUNT = 6;
constexpr int RESTORE_ON_SIGNALS[RESTORE_SIGNAL_COUNT] = {SIGHUP, SIGINT, SIGQUIT, SIGTERM, SIGALRM, SIGPIPE};

struct TerminalSignalState
{
    volatile sig_atomic_t active = 0;
    volatile sig_atomic_t flush_on_restore = 0;
    int fd = -1;
    struct termios original{};
    bool installed[RESTORE_SIGNAL_COUNT]{};
    struct sigaction previous_actions[RESTORE_SIGNAL_COUNT]{};
};

TerminalSignalState terminal_signal_state;

void restoreTerminalAndReraise(int signum)
{
    const int saved_errno = errno;

    if (terminal_signal_state.active)
    {
        const bool flush_input = terminal_signal_state.flush_on_restore != 0;
        terminal_signal_state.active = 0;
        terminal_signal_state.flush_on_restore = 0;
        int result = 0;
        do
            result = tcsetattr(terminal_signal_state.fd, TCSANOW, &terminal_signal_state.original);
        while (result == -1 && errno == EINTR);
        if (flush_input)
            (void)tcflush(terminal_signal_state.fd, TCIFLUSH);
    }

    for (size_t i = 0; i < RESTORE_SIGNAL_COUNT; ++i)
    {
        if (RESTORE_ON_SIGNALS[i] == signum && terminal_signal_state.installed[i])
        {
            terminal_signal_state.installed[i] = false;
            (void)sigaction(signum, &terminal_signal_state.previous_actions[i], nullptr);
            break;
        }
    }

    /// Re-raise the signal so the previous handler or default action takes effect with the
    /// terminal already restored. `signum` is masked during this handler, so delivery occurs
    /// immediately upon return.
    (void)raise(signum);
    errno = saved_errno;
}

sigset_t makeRestoreSignalMask()
{
    sigset_t mask{};
    (void)sigemptyset(&mask);
    for (int sig : RESTORE_ON_SIGNALS)
        (void)sigaddset(&mask, sig);
    return mask;
}

#if defined(OS_LINUX)
struct termios makeCanonicalReadMode(const struct termios & key_by_key_mode)
{
    struct termios mode = key_by_key_mode;
    mode.c_lflag |= ICANON;
    mode.c_lflag &= ~static_cast<tcflag_t>(ECHO | ECHONL);
    /// Disable canonical line-editing and special characters so bytes that arrive during the
    /// short read window are delivered verbatim instead of editing or signalling.
    static constexpr cc_t disabled = _POSIX_VDISABLE;
#ifdef VEOF
    mode.c_cc[VEOF] = disabled;
#endif
#ifdef VEOL
    mode.c_cc[VEOL] = disabled;
#endif
#ifdef VEOL2
    mode.c_cc[VEOL2] = disabled;
#endif
#ifdef VERASE
    mode.c_cc[VERASE] = disabled;
#endif
#ifdef VKILL
    mode.c_cc[VKILL] = disabled;
#endif
#ifdef VWERASE
    mode.c_cc[VWERASE] = disabled;
#endif
#ifdef VREPRINT
    mode.c_cc[VREPRINT] = disabled;
#endif
#ifdef VLNEXT
    mode.c_cc[VLNEXT] = disabled;
#endif
#ifdef VDISCARD
    mode.c_cc[VDISCARD] = disabled;
#endif
    return mode;
}
#endif

class KeyByKeyMode
{
public:
    explicit KeyByKeyMode(int fd_, bool flush_on_restore_ = false)
        : fd(fd_)
        , flush_on_restore(flush_on_restore_)
    {
        if (0 != tcgetattr(fd, &original))
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot get the settings of the terminal (tcgetattr)");

        key_by_key_mode = original;
        /// Disable software flow control so Ctrl+S and Ctrl+Q reach `readKey` (e.g. after Ctrl+V).
        key_by_key_mode.c_iflag &= ~static_cast<tcflag_t>(IXON);
        key_by_key_mode.c_lflag &= ~static_cast<tcflag_t>(ICANON | ECHO | ECHONL | ISIG | IEXTEN);
        key_by_key_mode.c_cc[VMIN] = 1;
        key_by_key_mode.c_cc[VTIME] = 0;
#if defined(OS_LINUX)
        canonical_read_mode = makeCanonicalReadMode(key_by_key_mode);
#endif

        const sigset_t block_mask = makeRestoreSignalMask();
        sigset_t saved_mask{};
        if (const int err = pthread_sigmask(SIG_BLOCK, &block_mask, &saved_mask); err != 0)
        {
            errno = err;
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot block terminal signals (pthread_sigmask)");
        }

        const auto restore_handlers_and_mask = [&]
        {
            terminal_signal_state.active = 0;
            terminal_signal_state.flush_on_restore = 0;
            terminal_signal_state.fd = -1;
            for (size_t i = 0; i < RESTORE_SIGNAL_COUNT; ++i)
            {
                if (terminal_signal_state.installed[i])
                {
                    (void)sigaction(RESTORE_ON_SIGNALS[i], &terminal_signal_state.previous_actions[i], nullptr);
                    terminal_signal_state.installed[i] = false;
                }
            }
            (void)pthread_sigmask(SIG_SETMASK, &saved_mask, nullptr);
        };

        terminal_signal_state.fd = fd;
        terminal_signal_state.flush_on_restore = flush_on_restore ? 1 : 0;
        terminal_signal_state.original = original;
        for (bool & installed : terminal_signal_state.installed)
            installed = false;

        struct sigaction new_act{};
        new_act.sa_mask = block_mask;
        new_act.sa_flags = 0;
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
        new_act.sa_handler = restoreTerminalAndReraise;
#pragma clang diagnostic pop

        for (size_t i = 0; i < RESTORE_SIGNAL_COUNT; ++i)
        {
            const int sig = RESTORE_ON_SIGNALS[i];
            struct sigaction old_act{};
            if (0 != sigaction(sig, nullptr, &old_act))
            {
                const int err = errno;
                restore_handlers_and_mask();
                errno = err;
                throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot query signal handler (sigaction)");
            }

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
            const bool is_ignored = !(old_act.sa_flags & SA_SIGINFO) && old_act.sa_handler == SIG_IGN;
#pragma clang diagnostic pop
            if (is_ignored)
                continue;

            terminal_signal_state.previous_actions[i] = old_act;
            if (0 != sigaction(sig, &new_act, nullptr))
            {
                const int err = errno;
                restore_handlers_and_mask();
                errno = err;
                throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot install signal handler (sigaction)");
            }
            terminal_signal_state.installed[i] = true;
        }

        terminal_signal_state.active = 1;

        /// With `TCSAFLUSH`, what was typed before is discarded, and not taken for an answer.
        if (0 != tcsetattr(fd, TCSAFLUSH, &key_by_key_mode))
        {
            const int err = errno;
            restore_handlers_and_mask();
            errno = err;
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot change the settings of the terminal (tcsetattr)");
        }

        (void)pthread_sigmask(SIG_SETMASK, &saved_mask, nullptr);
    }

    ~KeyByKeyMode()
    {
        const sigset_t block_mask = makeRestoreSignalMask();
        sigset_t saved_mask{};
        const bool masked = (0 == pthread_sigmask(SIG_BLOCK, &block_mask, &saved_mask));

        /// With `TCSAFLUSH`, unread input is discarded so trailing secret bytes cannot leak to the
        /// caller; with `TCSADRAIN`, what is typed ahead of the next prompt (e.g. after a menu)
        /// is kept. A terminal that does not take back the settings it had is gone, and there is
        /// nobody to tell about it.
        int result = 0;
        do
            result = tcsetattr(fd, flush_on_restore ? TCSAFLUSH : TCSADRAIN, &original);
        while (result == -1 && errno == EINTR);

        terminal_signal_state.active = 0;
        terminal_signal_state.flush_on_restore = 0;
        terminal_signal_state.fd = -1;
        for (size_t i = 0; i < RESTORE_SIGNAL_COUNT; ++i)
        {
            if (terminal_signal_state.installed[i])
            {
                (void)sigaction(RESTORE_ON_SIGNALS[i], &terminal_signal_state.previous_actions[i], nullptr);
                terminal_signal_state.installed[i] = false;
            }
        }

        if (masked)
            (void)pthread_sigmask(SIG_SETMASK, &saved_mask, nullptr);
    }

    KeyByKeyMode(const KeyByKeyMode &) = delete;
    KeyByKeyMode & operator=(const KeyByKeyMode &) = delete;

    [[nodiscard]] int getFd() const { return fd; }
    [[nodiscard]] bool isActive() const { return terminal_signal_state.active != 0; }

#if defined(OS_LINUX)
    bool enterCanonicalReadMode()
    {
        return switchMode(canonical_read_mode, /*throw_on_error=*/ true);
    }

    void leaveCanonicalReadMode(bool throw_on_error)
    {
        (void)switchMode(key_by_key_mode, throw_on_error);
    }
#endif

private:
#if defined(OS_LINUX)
    [[nodiscard]] bool switchMode(const struct termios & target_mode, bool throw_on_error) const
    {
        const sigset_t block_mask = makeRestoreSignalMask();
        sigset_t saved_mask{};
        const bool masked = (0 == pthread_sigmask(SIG_BLOCK, &block_mask, &saved_mask));

        if (!terminal_signal_state.active)
        {
            if (masked)
                (void)pthread_sigmask(SIG_SETMASK, &saved_mask, nullptr);
            return false;
        }

        int result = 0;
        do
            result = tcsetattr(fd, TCSANOW, &target_mode);
        while (result == -1 && errno == EINTR);

        const int err = errno;
        if (masked)
            (void)pthread_sigmask(SIG_SETMASK, &saved_mask, nullptr);

        if (result != 0 && throw_on_error)
        {
            errno = err;
            throw ErrnoException(ErrorCodes::SYSTEM_ERROR, "Cannot change the settings of the terminal (tcsetattr)");
        }
        return true;
    }
#endif

    const int fd;
    const bool flush_on_restore;
    struct termios original{};
    struct termios key_by_key_mode{};
#if defined(OS_LINUX)
    struct termios canonical_read_mode{};
#endif
};

#if defined(OS_LINUX)
class CanonicalReadGuard
{
public:
    explicit CanonicalReadGuard(KeyByKeyMode & mode_)
        : mode(mode_)
        , engaged(mode.enterCanonicalReadMode())
    {
    }

    [[nodiscard]] bool isEngaged() const { return engaged; }

    void release()
    {
        if (engaged)
        {
            engaged = false;
            mode.leaveCanonicalReadMode(/*throw_on_error=*/ true);
        }
    }

    ~CanonicalReadGuard()
    {
        if (engaged)
        {
            engaged = false;
            mode.leaveCanonicalReadMode(/*throw_on_error=*/ false);
        }
    }

    CanonicalReadGuard(const CanonicalReadGuard &) = delete;
    CanonicalReadGuard & operator=(const CanonicalReadGuard &) = delete;

private:
    KeyByKeyMode & mode;
    bool engaged = false;
};
#endif

#endif

enum class Key : uint8_t
{
    Character,
    Enter,
    Up,
    Down,
    PageUp,
    PageDown,
    Home,
    End,
    Backspace,
    /// Ctrl+U.
    EraseAll,
    /// Ctrl+V.
    LiteralNext,
    Escape,
    /// Ctrl+C.
    Interrupt,
    /// Ctrl+D.
    EndOfFile,
    /// The terminal is gone.
    InputEnded,
    /// A key that means nothing here.
    Other,
};

struct KeyPress
{
    Key key = Key::Other;
    /// For `Key::Character`: a byte of the character.
    char character = 0;
};

enum class ReadStatus : uint8_t
{
    Byte,
    Timeout,
    InputEnded,
};

#if defined(OS_WINDOWS)

void appendUTF8(String & to, uint32_t code_point)
{
    if (code_point < 0x80)
    {
        to += static_cast<char>(code_point);
    }
    else if (code_point < 0x800)
    {
        to += static_cast<char>(0xC0 | (code_point >> 6));
        to += static_cast<char>(0x80 | (code_point & 0x3F));
    }
    else if (code_point < 0x10000)
    {
        to += static_cast<char>(0xE0 | (code_point >> 12));
        to += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        to += static_cast<char>(0x80 | (code_point & 0x3F));
    }
    else
    {
        to += static_cast<char>(0xF0 | (code_point >> 18));
        to += static_cast<char>(0x80 | ((code_point >> 12) & 0x3F));
        to += static_cast<char>(0x80 | ((code_point >> 6) & 0x3F));
        to += static_cast<char>(0x80 | (code_point & 0x3F));
    }
}

/// Read a byte of the input. Waits for it without a limit if `timeout_milliseconds` is negative.
///
/// The console input is a queue of records, most of which carry no character - key releases,
/// focus changes, window resizes, mouse movement - so a plain `ReadFile` could block on them
/// after the console was signalled. The records are taken one by one until a key press with a
/// character comes.
ReadStatus readByte(KeyByKeyMode & mode, int timeout_milliseconds, unsigned char & byte)
{
    auto * handle = toConsoleHandle(mode.getFd());
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(timeout_milliseconds, 0));

    while (console_pending_bytes.empty())
    {
        DWORD wait_milliseconds = INFINITE;
        if (timeout_milliseconds >= 0)
        {
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
            wait_milliseconds = static_cast<DWORD>(std::max<int64_t>(left, 0));
        }

        const DWORD wait_result = WaitForSingleObject(handle, wait_milliseconds);
        if (wait_result == WAIT_TIMEOUT)
            return ReadStatus::Timeout;
        if (wait_result != WAIT_OBJECT_0)
            throw Exception(ErrorCodes::CANNOT_POLL, "Cannot wait for the input of the console");

        INPUT_RECORD record{};
        DWORD records_read = 0;
        if (!ReadConsoleInputW(handle, &record, 1, &records_read))
            throw Exception(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from the console");
        if (records_read == 0)
            return ReadStatus::InputEnded;

        if (record.EventType != KEY_EVENT || !record.Event.KeyEvent.bKeyDown)
            continue;

        const wchar_t character = record.Event.KeyEvent.uChar.UnicodeChar;
        if (character == 0)
            continue;

        uint32_t code_point = character;
        if (character >= 0xD800 && character < 0xDC00)
        {
            console_high_surrogate = character;
            continue;
        }
        if (character >= 0xDC00 && character < 0xE000)
        {
            if (console_high_surrogate == 0)
                continue;
            code_point = 0x10000 + ((static_cast<uint32_t>(console_high_surrogate) - 0xD800) << 10) + (character - 0xDC00);
        }
        console_high_surrogate = 0;

        for (WORD i = 0; i < std::max<WORD>(record.Event.KeyEvent.wRepeatCount, 1); ++i)
            appendUTF8(console_pending_bytes, code_point);
    }

    byte = static_cast<unsigned char>(console_pending_bytes.front());
    console_pending_bytes.erase(0, 1);
    return ReadStatus::Byte;
}

#else

/// Read a byte of the input. Waits for it without a limit if `timeout_milliseconds` is negative.
ReadStatus readByte(KeyByKeyMode & mode, int timeout_milliseconds, unsigned char & byte)
{
    const int fd = mode.getFd();
#if defined(OS_LINUX)
    const auto deadline = timeout_milliseconds >= 0
        ? std::optional(std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_milliseconds))
        : std::nullopt;

    while (true)
    {
        int remaining_ms = -1;
        if (deadline)
        {
            const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(*deadline - std::chrono::steady_clock::now()).count();
            remaining_ms = static_cast<int>(std::max<int64_t>(left, 0));
        }

        struct pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
        while (true)
        {
            const int ready = poll(&descriptor, 1, remaining_ms);
            if (ready > 0)
                break;
            if (ready == 0)
                return ReadStatus::Timeout;
            if (errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll the terminal");
            if (!mode.isActive())
                return ReadStatus::InputEnded;
            if (deadline)
            {
                const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(*deadline - std::chrono::steady_clock::now()).count();
                remaining_ms = static_cast<int>(std::max<int64_t>(left, 0));
            }
        }

        if (!mode.isActive())
            return ReadStatus::InputEnded;

        /// Linux's TTY audit subsystem (`tty_audit_add_data`) skips input only when `ICANON` is set
        /// and `ECHO` is clear at the time `read` runs. Wait for input in key-by-key mode, then
        /// switch to `ICANON` (with `ECHO` off and line-editing characters disabled) solely for the
        /// one-byte `read`, and switch back immediately afterwards.
        CanonicalReadGuard canonical_guard(mode);
        if (!canonical_guard.isEngaged())
            return ReadStatus::InputEnded;

        struct pollfd ready_descriptor{.fd = fd, .events = POLLIN, .revents = 0};
        int ready_now = 0;
        while (true)
        {
            ready_now = poll(&ready_descriptor, 1, 0);
            if (ready_now >= 0)
                break;
            if (errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll the terminal");
            if (!mode.isActive())
                return ReadStatus::InputEnded;
        }

        if (ready_now == 0)
        {
            canonical_guard.release();
            continue;
        }

        ssize_t bytes_read = 0;
        while (true)
        {
            bytes_read = ::read(fd, &byte, 1);
            if (bytes_read == 1)
            {
                canonical_guard.release();
                return ReadStatus::Byte;
            }
            if (bytes_read == 0)
            {
                canonical_guard.release();
                /// In canonical mode a lone NUL (`Ctrl+@`) makes `read` return 0 and consumes it;
                /// ignore it unless `poll` reported a hangup or error.
                if ((ready_descriptor.revents & (POLLHUP | POLLERR | POLLNVAL)) != 0)
                    return ReadStatus::InputEnded;
                break;
            }
            if (errno == EIO)
            {
                canonical_guard.release();
                return ReadStatus::InputEnded;
            }
            if (errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from the terminal");
            if (!mode.isActive())
                return ReadStatus::InputEnded;
        }
    }
#else
    if (timeout_milliseconds >= 0)
    {
        struct pollfd descriptor{.fd = fd, .events = POLLIN, .revents = 0};
        while (true)
        {
            const int ready = poll(&descriptor, 1, timeout_milliseconds);
            if (ready > 0)
                break;
            if (ready == 0)
                return ReadStatus::Timeout;
            if (errno != EINTR)
                throw ErrnoException(ErrorCodes::CANNOT_POLL, "Cannot poll the terminal");
            if (!mode.isActive())
                return ReadStatus::InputEnded;
        }
    }

    if (!mode.isActive())
        return ReadStatus::InputEnded;

    while (true)
    {
        const ssize_t bytes_read = ::read(fd, &byte, 1);
        if (bytes_read == 1)
            return ReadStatus::Byte;
        /// `EIO` is what reading from a terminal that has hung up may fail with.
        if (bytes_read == 0 || errno == EIO)
            return ReadStatus::InputEnded;
        if (errno != EINTR)
            throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read from the terminal");
        if (!mode.isActive())
            return ReadStatus::InputEnded;
    }
#endif
}

#endif

/// The key of a control sequence with the given parameter bytes and final byte, such as `ESC [ A`
/// of the Up arrow or `ESC [ 5 ~` of Page Up. A modifier, as in `ESC [ 1 ; 5 A` of Ctrl+Up, is
/// not looked at.
Key keyOfControlSequence(std::string_view parameters, unsigned char final_byte)
{
    switch (final_byte)
    {
        case 'A':
            return Key::Up;
        case 'B':
            return Key::Down;
        case 'H':
            return Key::Home;
        case 'F':
            return Key::End;
        case '~':
            if (parameters == "1" || parameters == "7")
                return Key::Home;
            if (parameters == "4" || parameters == "8")
                return Key::End;
            if (parameters == "5")
                return Key::PageUp;
            if (parameters == "6")
                return Key::PageDown;
            return Key::Other;
        default:
            return Key::Other;
    }
}

/// What follows an Esc byte: the rest of the sequence of a key, or nothing if it is the Esc key.
/// A sequence is read to its end even when the key means nothing here, so that its bytes are not
/// taken for typed characters.
Key readKeyAfterEscape(KeyByKeyMode & mode)
{
    unsigned char byte = 0;
    const auto next = [&] { return readByte(mode, ESCAPE_SEQUENCE_TIMEOUT_MILLISECONDS, byte); };

    switch (next())
    {
        case ReadStatus::InputEnded:
            return Key::InputEnded;
        case ReadStatus::Timeout:
            return Key::Escape;
        case ReadStatus::Byte:
            break;
    }

    /// Esc pressed twice.
    if (byte == 0x1B)
        return Key::Escape;

    /// `ESC O`: the sequences of the arrows, Home and End in the application mode of the keys.
    if (byte == 'O')
        return next() == ReadStatus::Byte ? keyOfControlSequence({}, byte) : Key::Other;

    /// Alt with a key.
    if (byte != '[')
        return Key::Other;

    /// `ESC [`: parameter and intermediate bytes, and a final byte.
    String parameters;
    for (size_t i = 0; i < MAX_ESCAPE_SEQUENCE_BYTES; ++i)
    {
        if (next() != ReadStatus::Byte)
            return Key::Other;
        if (byte >= 0x40 && byte <= 0x7E)
            return keyOfControlSequence(parameters, byte);
        parameters += static_cast<char>(byte);
    }
    return Key::Other;
}

KeyPress readKey(KeyByKeyMode & mode)
{
    unsigned char byte = 0;
    if (readByte(mode, -1, byte) == ReadStatus::InputEnded)
        return {.key = Key::InputEnded};

    switch (byte)
    {
        case '\r':
        case '\n':
            return {.key = Key::Enter};
        case 0x03:
            return {.key = Key::Interrupt};
        case 0x04:
            return {.key = Key::EndOfFile};
        case 0x08:
        case 0x7F:
            return {.key = Key::Backspace};
        /// Ctrl+N and Ctrl+P, as in the line editor.
        case 0x0E:
            return {.key = Key::Down};
        case 0x10:
            return {.key = Key::Up};
        case 0x15:
            return {.key = Key::EraseAll};
        case 0x16:
            return {.key = Key::LiteralNext};
        case 0x1B:
            return {.key = readKeyAfterEscape(mode)};
        default:
            break;
    }

    if (byte < 0x20)
        return {.key = Key::Other};
    return {.key = Key::Character, .character = static_cast<char>(byte)};
}

bool isContinuationByte(char c)
{
    return (static_cast<unsigned char>(c) & 0xC0) == 0x80;
}

size_t widthOf(std::string_view text)
{
    return UTF8::computeWidth(reinterpret_cast<const UInt8 *>(text.data()), text.size());
}

/// The text, cut so that it takes at most `width` columns.
String fitToWidth(std::string_view text, size_t width, bool unicode)
{
    if (widthOf(text) <= width)
        return String(text);

    const std::string_view ellipsis = unicode ? "…" : "...";
    const size_t ellipsis_width = widthOf(ellipsis);
    if (width <= ellipsis_width)
        return {};

    const size_t bytes = UTF8::computeBytesBeforeWidth(reinterpret_cast<const UInt8 *>(text.data()), text.size(), 0, width - ellipsis_width);
    return String(text.substr(0, bytes)) + String(ellipsis);
}

/// The text in lines of at most `width` columns, broken at the spaces. A word that is wider than
/// a line is cut.
VectorWithMemoryTracking<String> wrapToWidth(std::string_view text, size_t width)
{
    VectorWithMemoryTracking<String> lines;
    if (!width)
        return lines;

    String line;
    const auto end_line = [&]
    {
        if (!line.empty())
            lines.push_back(std::move(line));
        line.clear();
    };

    size_t pos = 0;
    while (pos < text.size())
    {
        const size_t space = std::min(text.find(' ', pos), text.size());
        std::string_view word = text.substr(pos, space - pos);
        pos = space + 1;
        if (word.empty())
            continue;

        if (!line.empty() && widthOf(line) + 1 + widthOf(word) > width)
            end_line();

        while (widthOf(word) > width)
        {
            const size_t bytes = UTF8::computeBytesBeforeWidth(reinterpret_cast<const UInt8 *>(word.data()), word.size(), 0, width);
            /// A character wider than the whole line: there is nothing to do about it.
            if (!bytes)
                return lines;
            lines.emplace_back(word.substr(0, bytes));
            word.remove_prefix(bytes);
        }

        if (!line.empty())
            line += ' ';
        line += word;
    }
    end_line();
    return lines;
}

bool containsWhateverTheCase(std::string_view text, std::string_view part)
{
    const auto lower = [](char c) { return isAlphaASCII(c) ? toLowerIfAlphaASCII(c) : c; };
    const auto same_letter = [&](char lhs, char rhs) { return lower(lhs) == lower(rhs); };
    return part.empty() || !std::ranges::search(text, part, same_letter).empty();
}

/// "●" has the East Asian Ambiguous width: a terminal of a Chinese, Japanese or Korean locale may
/// show it in two columns, and then the columns of the bullets could not be counted.
bool terminalShowsBulletInOneColumn()
{
    if (!terminalSupportsUTF8())
        return false;

    /// As in `terminalSupportsUTF8`.
    for (const char * name : {"LC_ALL", "LC_CTYPE", "LANG"})
    {
        const char * value = clickhouseGetEnv(name);
        if (value && *value)
        {
            const std::string_view locale(value);
            return !locale.starts_with("zh") && !locale.starts_with("ja") && !locale.starts_with("ko");
        }
    }
    /// On Windows, `terminalSupportsUTF8` checks the console output code page (`CP_UTF8`) rather
    /// than POSIX locale variables, so no locale variable is expected to be set.
    return true;
}

class MenuScreen
{
public:
    MenuScreen(KeyByKeyMode & mode_, WriteBuffer & out_, const TerminalMenu & menu_)
        : mode(mode_)
        , in_fd(mode_.getFd())
        , out(out_)
        , menu(menu_)
        , unicode(terminalSupportsUTF8())
        , selected_item(std::min(menu.selected, menu.items.size() - 1))
    {
    }

    std::optional<size_t> run()
    {
        writeString(HIDE_CURSOR, out);
        updateMatches();

        while (true)
        {
            draw();

            const auto press = readKey(mode);
            switch (press.key)
            {
                case Key::Enter:
                    if (matches.empty())
                        break;
                    finish(/*chosen=*/ true);
                    return selected_item;

                case Key::Escape:
                    /// The first Esc gives the search up, the next one gives the menu up.
                    if (!search.empty())
                    {
                        search.clear();
                        updateMatches();
                        break;
                    }
                    [[fallthrough]];
                case Key::Interrupt:
                case Key::EndOfFile:
                case Key::InputEnded:
                    finish(/*chosen=*/ false);
                    return {};

                case Key::Up:
                    select(position == 0 ? matches.size() - 1 : position - 1);
                    break;
                case Key::Down:
                    select(position + 1 == matches.size() ? 0 : position + 1);
                    break;
                case Key::PageUp:
                    select(position > visible_rows ? position - visible_rows : 0);
                    break;
                case Key::PageDown:
                    select(position + visible_rows);
                    break;
                case Key::Home:
                    select(0);
                    break;
                case Key::End:
                    select(matches.size());
                    break;

                case Key::Backspace:
                    if (!search.empty())
                    {
                        search.pop_back();
                        updateMatches();
                    }
                    break;
                case Key::EraseAll:
                    if (!search.empty())
                    {
                        search.clear();
                        updateMatches();
                    }
                    break;
                case Key::Character:
                    if (menu.search && isPrintableASCII(press.character) && search.size() < MAX_SEARCH_BYTES)
                    {
                        search += press.character;
                        updateMatches();
                    }
                    break;

                case Key::LiteralNext:
                case Key::Other:
                    break;
            }
        }
    }

    /// The cursor must not stay hidden, nor the screen held back, whatever went wrong.
    void restoreAfterFailure() noexcept
    {
        try
        {
            writeString(END_UPDATE, out);
            writeString(SHOW_CURSOR, out);
            out.next();
        }
        catch (...) /// NOLINT(bugprone-empty-catch)
        {
            /// Ok: the failure that brought us here is the one to report, and it is being thrown.
        }
    }

private:
    /// Select the match at `new_position`, or the last one if there are fewer.
    void select(size_t new_position)
    {
        if (matches.empty())
            return;
        position = std::min(new_position, matches.size() - 1);
        selected_item = matches[position];
    }

    /// The items that have the searched text, with the selection kept on its item if the item is
    /// still among them.
    void updateMatches()
    {
        matches.clear();
        for (size_t i = 0; i < menu.items.size(); ++i)
            if (containsWhateverTheCase(menu.items[i].text, search))
                matches.push_back(i);

        const auto kept = std::ranges::find(matches, selected_item);
        select(kept == matches.end() ? 0 : kept - matches.begin());
    }

    void erase()
    {
        if (drawn_rows)
            writeString(fmt::format("\033[{}A", drawn_rows), out);
        /// To the start of the line, and erase everything from there to the end of the screen.
        writeString("\r\033[J", out);
        drawn_rows = 0;
    }

    void draw()
    {
        writeString(BEGIN_UPDATE, out);
        erase();

        const auto [terminal_columns, terminal_rows] = getTerminalSize(in_fd);
        /// The last column is not written to, so that no line of the menu wraps: the cursor is
        /// moved back over the menu by the count of its lines.
        const size_t width = (terminal_columns ? terminal_columns : DEFAULT_TERMINAL_COLUMNS) - 1;

        /// The description of the selected item takes as many lines as the longest one of the
        /// descriptions does, so that the lines under it stay where they are.
        size_t description_rows = 0;
        for (const auto & item : menu.items)
            description_rows = std::max(description_rows, wrapToWidth(item.description, width).size());

        /// A menu taller than the screen would scroll its top away, out of the reach of the
        /// cursor. Besides the items and the description there are up to six more lines, and the
        /// line of the cursor.
        const size_t rows = terminal_rows ? terminal_rows : DEFAULT_TERMINAL_ROWS;
        const size_t other_rows = description_rows + 7;
        visible_rows = std::clamp<size_t>(rows > other_rows ? rows - other_rows : 1, 1, MAX_MENU_ROWS);

        /// Scroll so that the selection is on the screen.
        top = std::min(top, position);
        if (position >= top + visible_rows)
            top = position + 1 - visible_rows;
        if (top + visible_rows > matches.size())
            top = matches.size() > visible_rows ? matches.size() - visible_rows : 0;
        const size_t end = std::min(matches.size(), top + visible_rows);

        const auto line = [&](std::string_view style, std::string_view text)
        {
            writeString(style, out);
            writeString(fitToWidth(text, width, unicode), out);
            if (!style.empty())
                writeString(RESET, out);
            writeChar('\n', out);
            ++drawn_rows;
        };

        const std::string_view pointer = unicode ? "❯ " : "> ";
        const std::string_view up = unicode ? "↑" : "^";
        const std::string_view down = unicode ? "↓" : "v";

        if (top > 0)
            line(GRAY, fmt::format("  {} {} more", up, top));
        for (size_t i = top; i < end; ++i)
        {
            if (i == position)
                line(BOLD, String(pointer) + menu.items[matches[i]].text);
            else
                line({}, "  " + menu.items[matches[i]].text);
        }
        if (end < matches.size())
            line(GRAY, fmt::format("  {} {} more", down, matches.size() - end));
        if (matches.empty())
            line(GRAY, "  Nothing matches.");
        line({}, {});

        if (description_rows)
        {
            VectorWithMemoryTracking<String> description;
            if (!matches.empty())
                description = wrapToWidth(menu.items[selected_item].description, width);
            for (size_t i = 0; i < description_rows; ++i)
                line({}, i < description.size() ? std::string_view(description[i]) : std::string_view{});
            line({}, {});
        }

        const std::string_view arrows = unicode ? "↑/↓" : "Up/Down";
        if (!menu.search)
            line(GRAY, fmt::format("{} to move, Enter to choose, Esc to cancel", arrows));
        else if (search.empty())
            line(GRAY, fmt::format("{} to move, Enter to choose, Esc to cancel, type to search", arrows));
        else
        {
            line({}, "Search: " + search);
            line(GRAY, fmt::format("{} to move, Enter to choose, Esc to clear the search", arrows));
        }

        writeString(END_UPDATE, out);
        out.next();
    }

    /// Take the menu off the screen, and leave the line of the chosen item, if one was chosen.
    void finish(bool chosen)
    {
        erase();
        if (chosen)
        {
            const size_t terminal_columns = getTerminalWidth(in_fd);
            const size_t width = (terminal_columns ? terminal_columns : DEFAULT_TERMINAL_COLUMNS) - 1;
            writeString(fitToWidth(String(unicode ? "❯ " : "> ") + menu.items[selected_item].text, width, unicode), out);
            writeChar('\n', out);
        }
        writeString(SHOW_CURSOR, out);
        out.next();
    }

    KeyByKeyMode & mode;
    const int in_fd;
    WriteBuffer & out;
    const TerminalMenu & menu;
    const bool unicode;

    String search;
    /// The indices of the items that have the searched text.
    VectorWithMemoryTracking<size_t> matches;
    /// The selection: an index in `matches`, and the item at it.
    size_t position = 0;
    size_t selected_item = 0;
    /// The first of `matches` that is on the screen, and how many of them fit.
    size_t top = 0;
    size_t visible_rows = MAX_MENU_ROWS;
    /// The lines of the menu on the screen: the cursor is on the line after them.
    size_t drawn_rows = 0;
};

std::optional<String> readSecretInTerminalImpl(int in_fd, WriteBuffer & out, int out_fd, std::string_view prompt)
{
    const std::string_view bullet = terminalShowsBulletInOneColumn() ? "●" : "*";

    KeyByKeyMode mode(in_fd, /*flush_on_restore=*/ true);
    writeString(prompt, out);
    out.next();

    String secret;
    /// The columns that the prompt and the bullets take, as if they were on one endless line.
    size_t columns = widthOf(prompt);
    /// Whether the cursor is at the start of the line under the one where the last bullet is.
    bool under_last_bullet = false;

    const auto show_bullet = [&]
    {
        writeString(bullet, out);
        ++columns;
        under_last_bullet = false;
    };

    const auto erase_bullet = [&]
    {
        const size_t last = columns - 1;
        --columns;

        const size_t terminal_columns = getTerminalWidth(in_fd, out_fd);
        if (!terminal_columns)
        {
            writeString("\b \b", out);
            return;
        }

        /// A backspace does not take the cursor to the line above, so the cursor is put to the
        /// column of the last bullet by its number. After a character is written to the last
        /// column of a line, the cursor stays in that column until the next character is
        /// written. But after the bullet of the first column is erased, the cursor is left there:
        /// under the bullet that is erased next.
        const size_t column = last % terminal_columns;
        if (under_last_bullet)
            writeString("\033[A", out);
        under_last_bullet = column == 0;
        writeString(fmt::format("\033[{}G\033[K", column + 1), out);
    };

    /// A character is echoed as one bullet, at its first byte, and it is erased as a whole.
    const auto erase_character = [&]
    {
        bool had_bullet = false;
        while (!secret.empty() && !had_bullet)
        {
            had_bullet = !isContinuationByte(secret.back());
            secret.pop_back();
        }
        if (had_bullet)
            erase_bullet();
    };

    const auto append_byte = [&](char c)
    {
        if (secret.size() < MAX_SECRET_BYTES)
        {
            secret += c;
            if (!isContinuationByte(c))
                show_bullet();
        }
    };

    const auto end_line = [&]
    {
        writeChar('\n', out);
        out.next();
    };

    while (true)
    {
        const auto press = readKey(mode);
        switch (press.key)
        {
            case Key::Enter:
                end_line();
                return secret;

            case Key::EndOfFile:
                if (!secret.empty())
                    break;
                [[fallthrough]];
            case Key::Escape:
            case Key::Interrupt:
            case Key::InputEnded:
                end_line();
                return {};

            case Key::Backspace:
                erase_character();
                break;
            case Key::EraseAll:
                while (!secret.empty())
                    erase_character();
                break;

            case Key::LiteralNext:
            {
                unsigned char byte = 0;
                if (readByte(mode, -1, byte) == ReadStatus::InputEnded)
                {
                    end_line();
                    return {};
                }
                append_byte(static_cast<char>(byte));
                break;
            }

            case Key::Character:
                append_byte(press.character);
                break;

            case Key::Up:
            case Key::Down:
            case Key::PageUp:
            case Key::PageDown:
            case Key::Home:
            case Key::End:
            case Key::Other:
                break;
        }
        out.next();
    }
}

std::optional<String> readPasswordViaReadpassphrase(std::string_view prompt)
{
    String prompt_str(prompt);
    std::array<char, MAX_SECRET_BYTES + 1> buf{};
    SCOPE_EXIT({ std::fill(buf.begin(), buf.end(), '\0'); });
    errno = 0;
    if (auto * result = readpassphrase(prompt_str.c_str(), buf.data(), buf.size(), 0))
        return String(result);
    throw ErrnoException(ErrorCodes::CANNOT_READ_FROM_FILE_DESCRIPTOR, "Cannot read password");
}

}

std::optional<size_t> chooseInTerminal(int in_fd, WriteBuffer & out, const TerminalMenu & menu)
{
    if (menu.items.empty())
        return {};

    KeyByKeyMode mode(in_fd, /*flush_on_restore=*/ false);
    MenuScreen screen(mode, out, menu);
    try
    {
        return screen.run();
    }
    catch (...)
    {
        screen.restoreAfterFailure();
        throw;
    }
}

std::optional<String> readSecretInTerminal(int in_fd, WriteBuffer & out, std::string_view prompt)
{
    return readSecretInTerminalImpl(in_fd, out, STDERR_FILENO, prompt);
}

String escapeForPrompt(std::string_view text)
{
    String result;
    result.reserve(text.size());
    static constexpr char hex[] = "0123456789abcdef";
    for (const unsigned char byte : text)
    {
        if (byte >= 0x20 && byte < 0x7F)
        {
            result += static_cast<char>(byte);
        }
        else
        {
            result += "\\x";
            result += hex[(byte >> 4) & 0xF];
            result += hex[byte & 0xF];
        }
    }
    return result;
}

std::optional<String> readPassword(std::string_view prompt, bool * used_terminal)
{
#if defined(OS_WINDOWS)
    HANDLE conin = CreateFileA(
        "CONIN$", GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING, 0, nullptr);
    DWORD unused_mode = 0;
    int in_fd = -1;
    bool close_in_fd = false;

    if (conin != INVALID_HANDLE_VALUE)
    {
        if (GetConsoleMode(conin, &unused_mode))
        {
            in_fd = _open_osfhandle(reinterpret_cast<intptr_t>(conin), _O_RDWR);
            if (in_fd != -1)
                close_in_fd = true;
            else
                CloseHandle(conin);
        }
        else
        {
            CloseHandle(conin);
        }
    }

    if (in_fd == -1 && GetConsoleMode(GetStdHandle(STD_INPUT_HANDLE), &unused_mode))
        in_fd = _fileno(stdin);

    if (in_fd != -1)
    {
        SCOPE_EXIT({
            if (close_in_fd)
            {
                [[maybe_unused]] int closed = _close(in_fd);
            }
        });

        int out_fd = _fileno(stderr);
        bool close_out_fd = false;
        if (!GetConsoleMode(GetStdHandle(STD_ERROR_HANDLE), &unused_mode))
        {
            HANDLE conout = CreateFileA(
                "CONOUT$", GENERIC_READ | GENERIC_WRITE, FILE_SHARE_READ | FILE_SHARE_WRITE, nullptr, OPEN_EXISTING, 0, nullptr);
            if (conout != INVALID_HANDLE_VALUE)
            {
                const int fd = _open_osfhandle(reinterpret_cast<intptr_t>(conout), _O_RDWR);
                if (fd != -1)
                {
                    out_fd = fd;
                    close_out_fd = true;
                }
                else
                {
                    CloseHandle(conout);
                }
            }
        }

        SCOPE_EXIT({
            if (close_out_fd)
            {
                [[maybe_unused]] int closed = _close(out_fd);
            }
        });

        if (used_terminal)
            *used_terminal = true;
        WriteBufferFromFileDescriptor out(out_fd);
        auto result = readSecretInTerminalImpl(in_fd, out, out_fd, prompt);
        out.finalize();
        return result;
    }
#else
    const int tty_fd = ::open("/dev/tty", O_RDWR | O_CLOEXEC);
    if (tty_fd == -1 && errno != ENXIO && errno != ENOENT)
        throw ErrnoException(ErrorCodes::CANNOT_OPEN_FILE, "Cannot open /dev/tty");

    if (tty_fd != -1)
    {
        SCOPE_EXIT({
            [[maybe_unused]] int closed = ::close(tty_fd);
        });
        if (::isatty(tty_fd))
        {
            if (used_terminal)
                *used_terminal = true;
            WriteBufferFromFileDescriptor out(tty_fd);
            auto result = readSecretInTerminalImpl(tty_fd, out, tty_fd, prompt);
            out.finalize();
            return result;
        }
    }
    else if (::isatty(STDIN_FILENO))
    {
        if (used_terminal)
            *used_terminal = true;
        int out_fd = STDERR_FILENO;
        if (!::isatty(STDERR_FILENO))
        {
            const int flags = ::fcntl(STDIN_FILENO, F_GETFL);
            if (flags != -1 && (flags & O_ACCMODE) != O_RDONLY)
                out_fd = STDIN_FILENO;
        }
        WriteBufferFromFileDescriptor out(out_fd);
        auto result = readSecretInTerminalImpl(STDIN_FILENO, out, out_fd, prompt);
        out.finalize();
        return result;
    }
#endif

    if (used_terminal)
        *used_terminal = false;
    return readPasswordViaReadpassphrase(prompt);
}

}
