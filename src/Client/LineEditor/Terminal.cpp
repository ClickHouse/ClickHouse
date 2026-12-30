#include <Client/LineEditor/Terminal.h>

#include <Client/LineEditor/Key.h>
#include <Client/LineEditor/Unicode.h>
#include <Common/ErrnoException.h>
#include <Common/UTF8Helpers.h>
#include <base/clickhouseGetEnv.h>

#include <fmt/format.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <iterator>

#include <strings.h>

#if defined(OS_WINDOWS)
#include <IO/PlatformFileIO.h>

#include <io.h>
#include <Poco/UnWindows.h>
#else
#include <poll.h>
#include <sys/ioctl.h>
#include <unistd.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int CANNOT_SET_SIGNAL_HANDLER;
}
}
#endif

namespace DB::LineEditor
{

namespace
{

/// The terminals that do not understand the control sequences.
bool isUnsupportedTerminal()
{
    const char * term = clickhouseGetEnv("TERM");
    if (!term)
        return false;
    for (const char * unsupported : {"dumb", "cons25", "emacs"})
        if (0 == strcasecmp(term, unsupported))
            return true;
    return false;
}

#if defined(OS_WINDOWS)

/// The handle of a descriptor, or `INVALID_HANDLE_VALUE`.
HANDLE toHandle(int fd)
{
    return reinterpret_cast<HANDLE>(_get_osfhandle(fd));
}

/// Whether the descriptor is of a console. `isatty` does not tell it: it is true for every character device, such as `NUL`.
bool isConsole(int fd)
{
    auto * handle = toHandle(fd);
    DWORD mode = 0;
    return handle != INVALID_HANDLE_VALUE && GetConsoleMode(handle, &mode);
}

bool writeAll(int fd, const char * data, size_t size)
{
    while (size > 0)
    {
        const Int64 written = platformWrite(fd, data, size);
        if (written <= 0)
            return false;
        data += written;
        size -= static_cast<size_t>(written);
    }
    return true;
}

/// Whether a record of the input of a console is a key press that gives a character. Most of the records are not:
/// the releases of the keys, the keys that only modify the other ones, the changes of the focus and of the window size.
bool hasCharacter(const INPUT_RECORD & record)
{
    if (record.EventType != KEY_EVENT)
        return false;
    const KEY_EVENT_RECORD & key = record.Event.KeyEvent;
    if (key.uChar.UnicodeChar == 0)
        return false;
    /// A character that is entered by its code, with `Alt` and the digits, comes when `Alt` is released.
    /// The console also gives a pasted character this way when no key of the keyboard layout has it.
    return key.bKeyDown || key.wVirtualKeyCode == VK_MENU;
}

/// How long to wait for the input: until the deadline, or as long as it takes.
DWORD timeUntil(std::chrono::steady_clock::time_point deadline, bool has_deadline)
{
    if (!has_deadline)
        return INFINITE;
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now()).count();
    return static_cast<DWORD>(std::max<Int64>(left, 0));
}

#else

constexpr int READY_EVENTS = POLLIN | POLLHUP | POLLERR | POLLNVAL;

/// The write end of the pipe of the terminal that is notified about a change of the window size.
std::atomic<int> window_change_notification_fd{-1};

void windowChangeHandler(int)
{
    const int fd = window_change_notification_fd.load(std::memory_order_relaxed);
    if (fd < 0)
        return;
    const int saved_errno = errno;
    const char notification = 'r';
    /// The pipe does not block: if it is full, there are enough notifications in it already.
    [[maybe_unused]] const ssize_t res = ::write(fd, &notification, 1);
    errno = saved_errno;
}

/// A write to a terminal can be partial, or interrupted by a signal.
bool writeAll(int fd, const char * data, size_t size)
{
    while (size > 0)
    {
        const ssize_t written = ::write(fd, data, size);
        if (written < 0)
        {
            if (errno == EINTR)
                continue;
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                struct pollfd descriptor {.fd = fd, .events = POLLOUT, .revents = 0};
                if (::poll(&descriptor, 1, -1) < 0 && errno != EINTR)
                    return false;
                continue;
            }
            return false;
        }
        data += written;
        size -= static_cast<size_t>(written);
    }
    return true;
}

#endif

/// The modifiers of a key that a control sequence has as a parameter: one plus the sum of
/// 1 for `Shift`, 2 for `Alt`, 4 for `Ctrl`, and 8 for `Meta`.
UInt32 decodeModifiers(UInt32 parameter)
{
    if (parameter < 2)
        return 0;
    const UInt32 bits = parameter - 1;
    UInt32 modifiers = 0;
    if (bits & 1)
        modifiers |= Key::BASE_SHIFT;
    if (bits & (2 | 8))
        modifiers |= Key::BASE_META;
    if (bits & 4)
        modifiers |= Key::BASE_CONTROL;
    return modifiers;
}

/// The key of a sequence `CSI <number> ~`.
UInt32 decodeNumberedKey(UInt32 number)
{
    switch (number)
    {
        case 1: return Key::HOME;
        case 2: return Key::INSERT;
        case 3: return Key::DELETE;
        case 4: return Key::END;
        case 5: return Key::PAGE_UP;
        case 6: return Key::PAGE_DOWN;
        case 7: return Key::HOME;
        case 8: return Key::END;
        case 11: return Key::F1;
        case 12: return Key::F2;
        case 13: return Key::F3;
        case 14: return Key::F4;
        case 15: return Key::F5;
        case 17: return Key::F6;
        case 18: return Key::F7;
        case 19: return Key::F8;
        case 20: return Key::F9;
        case 21: return Key::F10;
        case 23: return Key::F11;
        case 24: return Key::F12;
        case 200: return Key::PASTE_START;
        case 201: return Key::PASTE_FINISH;
        default: return Key::UNKNOWN;
    }
}

/// The key of a sequence `CSI <letter>`, `CSI 1 ; <modifiers> <letter>` or `SS3 <letter>`.
UInt32 decodeLetterKey(UInt32 letter)
{
    switch (letter)
    {
        case 'A': return Key::UP;
        case 'B': return Key::DOWN;
        case 'C': return Key::RIGHT;
        case 'D': return Key::LEFT;
        case 'H': return Key::HOME;
        case 'F': return Key::END;
        case 'P': return Key::F1;
        case 'Q': return Key::F2;
        case 'R': return Key::F3;
        case 'S': return Key::F4;
        default: return Key::UNKNOWN;
    }
}

}

Terminal::Terminal(int in_fd_, int out_fd_, int err_fd_)
    : in_fd(in_fd_), out_fd(out_fd_), err_fd(err_fd_)
{
}

Terminal::~Terminal()
{
#if !defined(OS_WINDOWS)
    if (window_change_handler_installed)
    {
        sigaction(SIGWINCH, &original_window_change_action, nullptr);
        int expected = window_change_pipe.fds_rw[1];
        window_change_notification_fd.compare_exchange_strong(expected, -1);
    }
#endif
    disableRawMode();
}

#if !defined(OS_WINDOWS)

bool Terminal::isInputInteractive() const
{
    return isatty(in_fd);
}

bool Terminal::isOutputInteractive() const
{
    return isatty(out_fd);
}

bool Terminal::supportsEditing() const
{
    return !isUnsupportedTerminal();
}

bool Terminal::enableRawMode()
{
    if (raw_mode_enabled)
        return true;

    if (!isatty(in_fd) || tcgetattr(in_fd, &original_mode) == -1)
        return false;

    raw_mode = original_mode;
    /// Input: no signal on a break, no translation of a carriage return into a line feed, no parity check,
    /// no stripping of the eighth bit, no flow control with `Ctrl-S` and `Ctrl-Q`.
    raw_mode.c_iflag &= ~static_cast<tcflag_t>(BRKINT | ICRNL | INPCK | ISTRIP | IXON);
    /// The processing of the output stays: a line feed must still return the carriage.
    raw_mode.c_cflag |= CS8;
    /// No echo, no line buffering, no special meaning of `Ctrl-V`, no signals for `Ctrl-C` and `Ctrl-Z`.
    raw_mode.c_lflag &= ~static_cast<tcflag_t>(ECHO | ICANON | IEXTEN | ISIG);
    /// A read returns as soon as there is one byte.
    raw_mode.c_cc[VMIN] = 1;
    raw_mode.c_cc[VTIME] = 0;

    if (tcsetattr(in_fd, TCSADRAIN, &raw_mode) == -1)
        return false;
    raw_mode_enabled = true;

    if (window_change_handler_installed)
        window_change_notification_fd.store(window_change_pipe.fds_rw[1]);
    return true;
}

void Terminal::disableRawMode()
{
    if (!raw_mode_enabled)
        return;

    if (window_change_handler_installed)
    {
        int expected = window_change_pipe.fds_rw[1];
        window_change_notification_fd.compare_exchange_strong(expected, -1);
    }

    tcsetattr(in_fd, TCSADRAIN, &original_mode);
    raw_mode_enabled = false;
}

void Terminal::reapplyRawMode()
{
    if (raw_mode_enabled)
        tcsetattr(in_fd, TCSADRAIN, &raw_mode);
}

#endif

void Terminal::write(std::string_view data)
{
    if (frame_depth > 0)
    {
        frame.append(data);
        return;
    }
    if (write_failed)
        return;
    if (!writeOutput(data))
        write_failed = true;
}

bool Terminal::writeOutput(std::string_view data) const
{
#if defined(OS_WINDOWS)
    /// While a line is edited, a line feed does not return the carriage (see `enableRawMode`), so a carriage return
    /// is added here. On POSIX the driver of the terminal does it.
    if (raw_mode_enabled && data.contains('\n'))
    {
        std::string converted;
        converted.reserve(data.size() + 16);
        for (char c : data)
        {
            if (c == '\n')
                converted.push_back('\r');
            converted.push_back(c);
        }
        return writeAll(out_fd, converted.data(), converted.size());
    }
#endif
    return writeAll(out_fd, data.data(), data.size());
}

void Terminal::write(TextView text)
{
    write(std::string_view(encodeUTF8(text)));
}

Terminal::Frame::Frame(Terminal & terminal_)
    : terminal(terminal_), uncaught_exceptions(std::uncaught_exceptions())
{
    ++terminal.frame_depth;
}

Terminal::Frame::~Frame()
{
    --terminal.frame_depth;
    if (terminal.frame_depth > 0)
        return;

    /// A frame that an exception has not let to be drawn to its end is not shown at all: a part of it
    /// would leave the terminal in the middle of something, such as with a hidden cursor.
    if (std::uncaught_exceptions() > uncaught_exceptions)
    {
        terminal.frame.clear();
        return;
    }

    try
    {
        terminal.flushFrame();
    }
    catch (...)
    {
        /// Only an allocation can throw here. The frame is lost, and so is the picture on the screen.
        terminal.frame.clear();
        terminal.write_failed = true;
    }
}

void Terminal::flushFrame()
{
    if (frame.empty())
        return;

    /// The synchronized update (the private mode 2026): the terminal holds the screen until the end of
    /// the frame. A terminal that does not have the mode ignores it.
    static constexpr std::string_view begin_synchronized_update = "\033[?2026h";
    static constexpr std::string_view end_synchronized_update = "\033[?2026l";

    frame.insert(0, begin_synchronized_update);
    frame.append(end_synchronized_update);
    if (!write_failed && !writeOutput(frame))
        write_failed = true;
    frame.clear();
}

#if !defined(OS_WINDOWS)

int Terminal::getScreenColumns() const
{
    struct winsize size {};
    /// The width is zero in some environments, such as a debugger.
    if (ioctl(out_fd, TIOCGWINSZ, &size) == -1 || size.ws_col == 0)
        return 80;
    return size.ws_col;
}

int Terminal::getScreenRows() const
{
    struct winsize size {};
    if (ioctl(out_fd, TIOCGWINSZ, &size) == -1 || size.ws_row == 0)
        return 24;
    return size.ws_row;
}

#endif

void Terminal::jumpCursor(int column, int row_offset)
{
    char sequence[64];
    char * end = sequence;
    if (row_offset != 0)
        end = fmt::format_to(end, "\033[{}{}", row_offset > 0 ? row_offset : -row_offset, row_offset > 0 ? 'B' : 'A');
    /// The columns of a terminal are numbered from one.
    end = fmt::format_to(end, "\033[{}G", column + 1);
    write(std::string_view(sequence, end - sequence));
}

void Terminal::setCursorVisible(bool visible)
{
    write(std::string_view(visible ? "\033[?25h" : "\033[?25l"));
}

void Terminal::clearToEndOfScreen()
{
    write(std::string_view("\033[J"));
}

void Terminal::clearScreen()
{
    /// The screen and what has scrolled out of it. It is not a reset of the terminal (`ESC c`): that one also
    /// turns off the modes that are in use, such as the bracketed paste, and changes the shape of the cursor back.
    write(std::string_view("\033[0m\033[H\033[2J\033[3J"));
}

void Terminal::enableBracketedPaste()
{
    write(std::string_view("\033[?2004h"));
}

void Terminal::disableBracketedPaste()
{
    write(std::string_view("\033[?2004l"));
}

void Terminal::beep() const
{
    const char bell = '\a';
    writeAll(err_fd, &bell, 1);
}

#if !defined(OS_WINDOWS)

Terminal::Event Terminal::waitForInput(int timeout_ms)
{
    /// A pending resize is reported before the queued input, so the line is redrawn at the new size.
    if (window_change_handler_installed)
    {
        struct pollfd resize_descriptor {.fd = window_change_pipe.fds_rw[0], .events = POLLIN, .revents = 0};
        if (::poll(&resize_descriptor, 1, 0) > 0 && (resize_descriptor.revents & READY_EVENTS))
        {
            char notifications[64];
            [[maybe_unused]] const ssize_t res = ::read(window_change_pipe.fds_rw[0], notifications, sizeof(notifications));
            return Event::Resize;
        }
    }
    if (pending_input_pos < pending_input.size())
        return Event::Input;

    struct pollfd descriptors[2] {};
    descriptors[0].fd = in_fd;
    descriptors[0].events = POLLIN;
    descriptors[1].fd = window_change_pipe.fds_rw[0];
    descriptors[1].events = POLLIN;
    const nfds_t count = window_change_handler_installed ? 2 : 1;

    while (true)
    {
        descriptors[0].revents = 0;
        descriptors[1].revents = 0;
        const int ready = ::poll(descriptors, count, timeout_ms > 0 ? timeout_ms : -1);
        if (ready < 0)
        {
            if (errno == EINTR)
                continue;
            /// The read that follows reports what is wrong with the input.
            return Event::Input;
        }
        if (ready == 0)
            return Event::Timeout;

        if (count == 2 && (descriptors[1].revents & READY_EVENTS))
        {
            /// Many notifications mean the same as one.
            char notifications[64];
            [[maybe_unused]] const ssize_t res = ::read(window_change_pipe.fds_rw[0], notifications, sizeof(notifications));
            return Event::Resize;
        }
        if (descriptors[0].revents & READY_EVENTS)
            return Event::Input;
    }
}

/// Returns the next byte of the input, or -1 if there is none: the time is out, or the input has ended or failed.
int Terminal::readByte(int timeout_ms)
{
    if (pending_input_pos < pending_input.size())
        return static_cast<unsigned char>(pending_input[pending_input_pos++]);

    /// Without a limit of time, a read waits for the input itself.
    bool wait = timeout_ms >= 0;
    while (true)
    {
        if (wait)
        {
            struct pollfd descriptor {.fd = in_fd, .events = POLLIN, .revents = 0};
            const int ready = ::poll(&descriptor, 1, timeout_ms);
            if (ready < 0 && errno == EINTR)
                continue;
            /// Any event is a reason to read, not only the presence of data: at a hangup the read reports the end of the input.
            if (ready <= 0)
                return -1;
        }

        UInt8 byte = 0;
        const ssize_t size = ::read(in_fd, &byte, 1);
        if (size == 1)
            return byte;
        if (size < 0 && errno == EINTR)
            continue;
        if (size < 0 && (errno == EAGAIN || errno == EWOULDBLOCK) && timeout_ms < 0)
        {
            /// The descriptor does not block.
            wait = true;
            continue;
        }
        return -1;
    }
}

std::optional<UInt32> Terminal::readCharacter(int timeout_ms)
{
    while (true)
    {
        const int byte = readByte(timeout_ms);
        if (byte < 0)
            return std::nullopt;
        const UInt8 octet = static_cast<UInt8>(byte);

        /// A sequence that is broken off is dropped, and the byte begins a new one.
        if (pending_sequence_size > 0 && !UTF8::isContinuationOctet(octet))
            pending_sequence_size = 0;

        if (pending_sequence_size == 0)
        {
            if (octet < 0x80)
                return octet;
            pending_sequence_expected_size = UTF8::seqLength(octet);
            /// A continuation byte without a beginning, or a byte that UTF-8 does not have.
            if (pending_sequence_expected_size < 2)
                continue;
            pending_sequence[0] = octet;
            pending_sequence_size = 1;
            continue;
        }

        pending_sequence[pending_sequence_size] = octet;
        ++pending_sequence_size;
        if (pending_sequence_size < pending_sequence_expected_size)
            continue;

        pending_sequence_size = 0;
        if (!UTF8::isLegalSequence(pending_sequence, pending_sequence_expected_size))
            continue;
        return decodeUTF8(std::string_view(reinterpret_cast<const char *>(pending_sequence), pending_sequence_expected_size))[0];
    }
}

#endif

std::optional<UInt32> Terminal::readKey()
{
    auto c = readCharacter();
    if (!c)
        return std::nullopt;

    UInt32 modifiers = 0;
    while (*c == Key::ESCAPE)
    {
        /// Either the `Esc` key, or the beginning of the sequence of a key, or the prefix that terminals
        /// send for a key with `Alt`. The `Esc` key is recognized by nothing following it soon.
        c = readCharacter(escape_delay_ms > 0 ? escape_delay_ms : -1);
        if (!c)
            return Key::ESCAPE;
        if (*c == '[')
            return readControlSequence(modifiers);
        if (*c == 'O')
            return readSingleShiftSequence(modifiers);
        modifiers = Key::BASE_META;
    }

    if (*c == 0x7F)
        return modifiers | Key::BACKSPACE;
    if (isControlCode(*c))
        return modifiers | Key::control(controlToKey(*c));
    return modifiers | *c;
}

/// The control sequences of ECMA-48: `ESC [`, the parameter bytes (digits and separators),
/// the intermediate bytes, and the final byte that tells what the sequence is.
/// Every well-formed sequence is read to its end, also the ones that are not keys known to the editor,
/// so that their remains are not taken for typed characters.
std::optional<UInt32> Terminal::readControlSequence(UInt32 modifiers)
{
    static constexpr size_t max_parameters = 4;
    UInt32 parameters[max_parameters] {};
    size_t parameters_count = 0;
    bool has_parameter = false;
    bool recognizable = true;
    UInt32 final_byte = 0;

    while (true)
    {
        const auto c = readCharacter();
        if (!c)
            return std::nullopt;

        if (*c >= '0' && *c <= '9')
        {
            if (!has_parameter)
            {
                has_parameter = true;
                if (parameters_count < max_parameters)
                    ++parameters_count;
                else
                    recognizable = false;
            }
            UInt32 & parameter = parameters[parameters_count - 1];
            /// No key has a parameter this large.
            if (parameter < 100000)
                parameter = parameter * 10 + (*c - '0');
        }
        else if (*c == ';')
        {
            /// An omitted parameter is zero.
            if (!has_parameter)
            {
                if (parameters_count < max_parameters)
                    ++parameters_count;
                else
                    recognizable = false;
            }
            has_parameter = false;
        }
        else if (*c >= 0x20 && *c <= 0x3F)
        {
            /// The other parameter bytes (the private sequences) and the intermediate bytes: nothing that a key sends.
            recognizable = false;
        }
        else
        {
            final_byte = *c;
            break;
        }
    }

    if (!recognizable)
        return Key::UNKNOWN;

    if (final_byte == '~')
    {
        if (parameters_count == 0 || parameters_count > 2)
            return Key::UNKNOWN;
        const UInt32 key = decodeNumberedKey(parameters[0]);
        if (key == Key::UNKNOWN || key == Key::PASTE_START || key == Key::PASTE_FINISH)
            return key;
        return modifiers | decodeModifiers(parameters[1]) | key;
    }

    if (final_byte == 'Z' && parameters_count == 0)
        return modifiers | Key::shift(Key::TAB);

    /// `CSI A` or `CSI 1 ; <modifiers> A`.
    if (parameters_count > 2 || (parameters_count > 0 && parameters[0] != 1))
        return Key::UNKNOWN;
    const UInt32 key = decodeLetterKey(final_byte);
    if (key == Key::UNKNOWN)
        return key;
    return modifiers | decodeModifiers(parameters[1]) | key;
}

/// `ESC O` and a letter: the keys of the application mode of the keypad, and the first four functional keys.
std::optional<UInt32> Terminal::readSingleShiftSequence(UInt32 modifiers)
{
    const auto c = readCharacter();
    if (!c)
        return std::nullopt;

    switch (*c)
    {
        /// The arrows with `Ctrl` of `rxvt`.
        case 'a': return modifiers | Key::control(Key::UP);
        case 'b': return modifiers | Key::control(Key::DOWN);
        case 'c': return modifiers | Key::control(Key::RIGHT);
        case 'd': return modifiers | Key::control(Key::LEFT);
        default: break;
    }

    const UInt32 key = decodeLetterKey(*c);
    if (key == Key::UNKNOWN)
        return key;
    return modifiers | key;
}

Text Terminal::readVerbatim()
{
    static constexpr size_t max_size = 32;

    Text res;
    auto c = readCharacter();
    if (!c)
        return res;
    res.push_back(*c);

    /// A key that sends an escape sequence: the rest of the sequence is what the key has already sent.
    /// Any other key is one character, so that what is typed after it does not depend on the timing.
    if (*c == Key::ESCAPE)
    {
        while (res.size() < max_size)
        {
            c = readCharacter(0);
            if (!c)
                break;
            res.push_back(*c);
        }
    }
    return res;
}

void Terminal::pushPendingInput(std::string_view bytes)
{
    if (pending_input_pos == pending_input.size())
    {
        pending_input.clear();
        pending_input_pos = 0;
    }
    pending_input.append(bytes);
}

#if !defined(OS_WINDOWS)

void Terminal::installWindowChangeHandler()
{
    if (window_change_handler_installed)
        return;

    window_change_pipe.open();
    window_change_pipe.setNonBlockingReadWrite();

    struct sigaction action {};
    sigemptyset(&action.sa_mask);
    action.sa_flags = SA_RESTART;
    /// Some C libraries (the one of Emscripten, for example) define `sa_handler` as a macro
    /// that has its own name inside, which triggers `-Wdisabled-macro-expansion`.
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wdisabled-macro-expansion"
    action.sa_handler = &windowChangeHandler;
#pragma clang diagnostic pop
    if (sigaction(SIGWINCH, &action, &original_window_change_action) == -1)
        throw ErrnoException(ErrorCodes::CANNOT_SET_SIGNAL_HANDLER, "Cannot set the handler of the signal SIGWINCH");

    window_change_handler_installed = true;
    if (raw_mode_enabled)
        window_change_notification_fd.store(window_change_pipe.fds_rw[1]);
}

#else

/// The same for a console of Windows.

bool Terminal::isInputInteractive() const
{
    return isConsole(in_fd);
}

bool Terminal::isOutputInteractive() const
{
    return isConsole(out_fd);
}

bool Terminal::supportsEditing() const
{
    if (isUnsupportedTerminal())
        return false;

    /// The line is drawn with control sequences on the screen buffer of the console, whose window gives the size:
    /// an output that is redirected is not it. The program asks every console it writes to at startup to interpret
    /// the control sequences, and a console that is too old for it shows them as text.
    auto * output = toHandle(out_fd);
    DWORD output_mode = 0;
    if (output == INVALID_HANDLE_VALUE || !GetConsoleMode(output, &output_mode) || !(output_mode & ENABLE_VIRTUAL_TERMINAL_PROCESSING))
        return false;

    /// The same for the keys: they are read as the control sequences of a terminal. The only way to find out
    /// whether the console can do it is to ask for it.
    auto * input = toHandle(in_fd);
    DWORD input_mode = 0;
    if (input == INVALID_HANDLE_VALUE || !GetConsoleMode(input, &input_mode))
        return false;
    if (input_mode & ENABLE_VIRTUAL_TERMINAL_INPUT)
        return true;
    if (!SetConsoleMode(input, input_mode | ENABLE_VIRTUAL_TERMINAL_INPUT))
        return false;
    SetConsoleMode(input, input_mode);
    return true;
}

bool Terminal::enableRawMode()
{
    if (raw_mode_enabled)
        return true;

    auto * input = toHandle(in_fd);
    DWORD mode = 0;
    if (input == INVALID_HANDLE_VALUE || !GetConsoleMode(input, &mode))
        return false;

    original_mode = mode;
    /// The console does not edit the line and does not show what is typed; `Ctrl-C` is a key like the others
    /// and not a console control event; the arrows and the other special keys come as the same control sequences
    /// as from a terminal; a change of the window size comes as a record of the input.
    raw_mode = (mode & ~static_cast<DWORD>(ENABLE_LINE_INPUT | ENABLE_ECHO_INPUT | ENABLE_PROCESSED_INPUT))
        | ENABLE_VIRTUAL_TERMINAL_INPUT | ENABLE_WINDOW_INPUT;

    /// The output. A terminal does not move the cursor to the next row right after the last column is filled:
    /// it waits for the next character, and the calculation of what is where on the screen relies on it.
    /// A console does the same only with `DISABLE_NEWLINE_AUTO_RETURN` (the newer ones do it whenever they interpret
    /// control sequences, the older ones move the cursor at once without it). The same flag makes a line feed
    /// not return the carriage, which is why `writeOutput` adds a carriage return. The mode is of the screen buffer,
    /// so a message that something else writes to the console at this time (a failure to load the suggestions
    /// in the background) continues from the column where its previous line has ended. The line is drawn from
    /// the first column every time, so only that message looks wrong.
    auto * output = toHandle(out_fd);
    DWORD output_mode = 0;
    if (output == INVALID_HANDLE_VALUE || !GetConsoleMode(output, &output_mode))
        return false;
    original_output_mode = output_mode;
    raw_output_mode = output_mode | ENABLE_PROCESSED_OUTPUT | ENABLE_WRAP_AT_EOL_OUTPUT
        | ENABLE_VIRTUAL_TERMINAL_PROCESSING | DISABLE_NEWLINE_AUTO_RETURN;

    if (!SetConsoleMode(input, raw_mode))
        return false;
    if (!SetConsoleMode(output, raw_output_mode))
    {
        SetConsoleMode(input, original_mode);
        return false;
    }
    raw_mode_enabled = true;
    return true;
}

void Terminal::disableRawMode()
{
    if (!raw_mode_enabled)
        return;

    SetConsoleMode(toHandle(out_fd), original_output_mode);
    SetConsoleMode(toHandle(in_fd), original_mode);
    raw_mode_enabled = false;
}

void Terminal::reapplyRawMode()
{
    if (!raw_mode_enabled)
        return;

    SetConsoleMode(toHandle(in_fd), raw_mode);
    SetConsoleMode(toHandle(out_fd), raw_output_mode);
}

int Terminal::getScreenColumns() const
{
    /// The width of the screen buffer, not of the window: a text wraps at the right edge of the buffer,
    /// and the window, which can be narrower, only shows a part of it.
    CONSOLE_SCREEN_BUFFER_INFO info {};
    if (!GetConsoleScreenBufferInfo(toHandle(out_fd), &info) || info.dwSize.X <= 0)
        return 80;
    return info.dwSize.X;
}

int Terminal::getScreenRows() const
{
    /// The height of the window: the buffer also has the rows that have scrolled out of it.
    CONSOLE_SCREEN_BUFFER_INFO info {};
    if (!GetConsoleScreenBufferInfo(toHandle(out_fd), &info) || info.srWindow.Bottom < info.srWindow.Top)
        return 24;
    return info.srWindow.Bottom - info.srWindow.Top + 1;
}

Terminal::Event Terminal::waitForInput(int timeout_ms)
{
    auto * handle = toHandle(in_fd);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(timeout_ms, 0));

    while (true)
    {
        if (window_change_pending)
        {
            window_change_pending = false;
            return Event::Resize;
        }
        if (repeated_character_count > 0)
            return Event::Input;

        const DWORD waited = WaitForSingleObject(handle, timeUntil(deadline, timeout_ms > 0));
        if (waited == WAIT_TIMEOUT)
            return Event::Timeout;
        /// The read that follows reports what is wrong with the input.
        if (waited != WAIT_OBJECT_0)
            return Event::Input;

        /// The console is ready when it has any record. The ones that are not keys are taken out of the queue here,
        /// so that it is a key that the caller is told about.
        INPUT_RECORD record {};
        DWORD count = 0;
        if (!PeekConsoleInputW(handle, &record, 1, &count))
            return Event::Input;
        if (count == 0)
            continue;
        if (hasCharacter(record))
            return Event::Input;
        if (!ReadConsoleInputW(handle, &record, 1, &count))
            return Event::Input;
        if (count == 1 && record.EventType == WINDOW_BUFFER_SIZE_EVENT)
            return Event::Resize;
    }
}

/// A console gives characters, not bytes: UTF-16, a record of the input for every code unit.
std::optional<UInt32> Terminal::readCharacter(int timeout_ms)
{
    auto * handle = toHandle(in_fd);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(timeout_ms, 0));

    while (true)
    {
        if (repeated_character_count > 0)
        {
            --repeated_character_count;
            return repeated_character;
        }

        /// Without a limit of time, a read waits for the input itself.
        if (timeout_ms >= 0 && WaitForSingleObject(handle, timeUntil(deadline, true)) != WAIT_OBJECT_0)
            return std::nullopt;

        INPUT_RECORD record {};
        DWORD count = 0;
        if (!ReadConsoleInputW(handle, &record, 1, &count) || count == 0)
            return std::nullopt;

        if (record.EventType == WINDOW_BUFFER_SIZE_EVENT)
        {
            /// It is not lost: `waitForInput` tells about it the next time.
            window_change_pending = true;
            continue;
        }
        if (!hasCharacter(record))
            continue;

        const KEY_EVENT_RECORD & key = record.Event.KeyEvent;
        UInt32 character = key.uChar.UnicodeChar;
        if (character >= 0xD800 && character < 0xDC00)
        {
            pending_high_surrogate = character;
            continue;
        }
        if (character >= 0xDC00 && character < 0xE000)
        {
            /// The second half of a character without the first one.
            if (pending_high_surrogate == 0)
                continue;
            character = 0x10000 + ((pending_high_surrogate - 0xD800) << 10) + (character - 0xDC00);
        }
        pending_high_surrogate = 0;

        repeated_character = character;
        repeated_character_count = std::max<size_t>(key.wRepeatCount, 1) - 1;
        return character;
    }
}

bool Terminal::readLineFromConsole(std::string & line)
{
    line.clear();
    while (true)
    {
        char c = 0;
        if (platformRead(in_fd, &c, 1) <= 0)
            return !line.empty();
        if (c == '\n')
            return true;
        line.push_back(c);
    }
}

void Terminal::installWindowChangeHandler()
{
    /// A console tells about a change of the window size in its input: see `waitForInput`.
}

#endif

}
