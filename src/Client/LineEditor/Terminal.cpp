#include <Client/LineEditor/Terminal.h>

#include <Client/LineEditor/Key.h>
#include <Client/LineEditor/Unicode.h>
#include <Common/ErrnoException.h>
#include <Common/UTF8Helpers.h>

#include <fmt/format.h>

#include <atomic>
#include <cerrno>
#include <exception>
#include <iterator>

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

namespace DB::LineEditor
{

namespace
{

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

/// The modifiers of a key that a control sequence has as a parameter: one plus the sum of
/// 1 for `Shift`, 2 for `Alt`, 4 for `Ctrl`, and 8 for `Meta`.
char32_t decodeModifiers(UInt32 parameter)
{
    if (parameter < 2)
        return 0;
    const UInt32 bits = parameter - 1;
    char32_t modifiers = 0;
    if (bits & 1)
        modifiers |= Key::BASE_SHIFT;
    if (bits & (2 | 8))
        modifiers |= Key::BASE_META;
    if (bits & 4)
        modifiers |= Key::BASE_CONTROL;
    return modifiers;
}

/// The key of a sequence `CSI <number> ~`.
char32_t decodeNumberedKey(UInt32 number)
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
char32_t decodeLetterKey(char32_t letter)
{
    switch (letter)
    {
        case U'A': return Key::UP;
        case U'B': return Key::DOWN;
        case U'C': return Key::RIGHT;
        case U'D': return Key::LEFT;
        case U'H': return Key::HOME;
        case U'F': return Key::END;
        case U'P': return Key::F1;
        case U'Q': return Key::F2;
        case U'R': return Key::F3;
        case U'S': return Key::F4;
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
    if (window_change_handler_installed)
    {
        sigaction(SIGWINCH, &original_window_change_action, nullptr);
        int expected = window_change_pipe.fds_rw[1];
        window_change_notification_fd.compare_exchange_strong(expected, -1);
    }
    disableRawMode();
}

bool Terminal::isInputInteractive() const
{
    return isatty(in_fd);
}

bool Terminal::isOutputInteractive() const
{
    return isatty(out_fd);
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

void Terminal::write(std::string_view data)
{
    if (frame_depth > 0)
    {
        frame.append(data);
        return;
    }
    if (write_failed)
        return;
    if (!writeAll(out_fd, data.data(), data.size()))
        write_failed = true;
}

void Terminal::write(std::u32string_view text)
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
    if (!write_failed && !writeAll(out_fd, frame.data(), frame.size()))
        write_failed = true;
    frame.clear();
}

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

Terminal::Event Terminal::waitForInput(int timeout_ms)
{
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

std::optional<char32_t> Terminal::readCharacter(int timeout_ms)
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

std::optional<char32_t> Terminal::readKey()
{
    auto c = readCharacter();
    if (!c)
        return std::nullopt;

    char32_t modifiers = 0;
    while (*c == Key::ESCAPE)
    {
        /// Either the `Esc` key, or the beginning of the sequence of a key, or the prefix that terminals
        /// send for a key with `Alt`. The `Esc` key is recognized by nothing following it soon.
        c = readCharacter(escape_delay_ms > 0 ? escape_delay_ms : -1);
        if (!c)
            return Key::ESCAPE;
        if (*c == U'[')
            return readControlSequence(modifiers);
        if (*c == U'O')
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
std::optional<char32_t> Terminal::readControlSequence(char32_t modifiers)
{
    static constexpr size_t max_parameters = 4;
    UInt32 parameters[max_parameters] {};
    size_t parameters_count = 0;
    bool has_parameter = false;
    bool recognizable = true;
    char32_t final_byte = 0;

    while (true)
    {
        const auto c = readCharacter();
        if (!c)
            return std::nullopt;

        if (*c >= U'0' && *c <= U'9')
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
                parameter = parameter * 10 + (*c - U'0');
        }
        else if (*c == U';')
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

    if (final_byte == U'~')
    {
        if (parameters_count == 0 || parameters_count > 2)
            return Key::UNKNOWN;
        const char32_t key = decodeNumberedKey(parameters[0]);
        if (key == Key::UNKNOWN || key == Key::PASTE_START || key == Key::PASTE_FINISH)
            return key;
        return modifiers | decodeModifiers(parameters[1]) | key;
    }

    if (final_byte == U'Z' && parameters_count == 0)
        return modifiers | Key::shift(Key::TAB);

    /// `CSI A` or `CSI 1 ; <modifiers> A`.
    if (parameters_count > 2 || (parameters_count > 0 && parameters[0] != 1))
        return Key::UNKNOWN;
    const char32_t key = decodeLetterKey(final_byte);
    if (key == Key::UNKNOWN)
        return key;
    return modifiers | decodeModifiers(parameters[1]) | key;
}

/// `ESC O` and a letter: the keys of the application mode of the keypad, and the first four functional keys.
std::optional<char32_t> Terminal::readSingleShiftSequence(char32_t modifiers)
{
    const auto c = readCharacter();
    if (!c)
        return std::nullopt;

    switch (*c)
    {
        /// The arrows with `Ctrl` of `rxvt`.
        case U'a': return modifiers | Key::control(Key::UP);
        case U'b': return modifiers | Key::control(Key::DOWN);
        case U'c': return modifiers | Key::control(Key::RIGHT);
        case U'd': return modifiers | Key::control(Key::LEFT);
        default: break;
    }

    const char32_t key = decodeLetterKey(*c);
    if (key == Key::UNKNOWN)
        return key;
    return modifiers | key;
}

std::u32string Terminal::readVerbatim()
{
    static constexpr size_t max_size = 32;

    std::u32string res;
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

}
