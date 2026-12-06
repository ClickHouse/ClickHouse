#pragma once

#include <Common/PipeFDs.h>
#include <base/types.h>

#include <optional>
#include <string>
#include <string_view>

#include <signal.h>
#include <termios.h>

namespace DB::LineEditor
{

/// The terminal that the line editor works with: a pair of file descriptors of a terminal device
/// (the ones of the process, or the ones of a pseudo-terminal of an embedded client session).
///
/// Reads key presses and writes text and control sequences. An object keeps no state outside of itself,
/// so several terminals can be used in one process at the same time, each one from its own thread.
/// The only exception is the notification about a change of the window size, see `installWindowChangeHandler`.
///
/// The input is read one byte at a time and is never buffered: the code around the editor also reads
/// from the same descriptor, and checks it for pending input with `poll`.
class Terminal
{
public:
    Terminal(int in_fd_, int out_fd_, int err_fd_);
    ~Terminal();

    Terminal(const Terminal &) = delete;
    Terminal & operator=(const Terminal &) = delete;

    [[nodiscard]] bool isInputInteractive() const;
    [[nodiscard]] bool isOutputInteractive() const;

    /// Switches the terminal to the mode where every key press is delivered at once, without an echo
    /// and without the processing of `Ctrl-C` and the like. Returns false if it is not possible.
    bool enableRawMode();
    void disableRawMode();
    /// Sets the raw mode again, after something else could have changed the mode of the terminal.
    void reapplyRawMode();

    /// A failure to write is remembered instead of being thrown: a terminal that went away is not an error
    /// of the program, it is the end of the session, and the caller finds it out with `hasWriteFailed`
    /// at a point where it can stop. After a failure, nothing is written until `resetWriteFailure`.
    void write(std::string_view data);
    void write(std::u32string_view text);
    [[nodiscard]] bool hasWriteFailed() const { return write_failed; }
    void resetWriteFailure() { write_failed = false; }

    /// While a frame is open, the output is collected, and the end of the outermost frame sends it
    /// with a single `write` as a synchronized update, so the terminal never shows a half-drawn screen.
    class Frame
    {
    public:
        explicit Frame(Terminal & terminal_);
        ~Frame();

        Frame(const Frame &) = delete;
        Frame & operator=(const Frame &) = delete;

    private:
        Terminal & terminal;
        const int uncaught_exceptions;
    };

    [[nodiscard]] int getScreenColumns() const;
    [[nodiscard]] int getScreenRows() const;

    /// Moves the cursor to a column of the row that is `row_offset` rows below the current one (above, if negative).
    void jumpCursor(int column, int row_offset);
    void setCursorVisible(bool visible);
    void clearToEndOfScreen();
    void clearScreen();
    void enableBracketedPaste();
    void disableBracketedPaste();
    void beep() const;

    enum class Event
    {
        Input,
        Timeout,
        Resize,
    };

    /// Waits until there is something to read, or the size of the window changes.
    /// A timeout that is not positive means to wait as long as it takes.
    Event waitForInput(int timeout_ms);

    /// The next character of the input, or nothing at its end. The timeout is the one of `poll`:
    /// negative to wait as long as it takes, zero to take only what is already there.
    /// Bytes that are not well-formed UTF-8 are skipped.
    std::optional<char32_t> readCharacter(int timeout_ms = -1);

    /// The next key press, as a code of `Key`, or nothing at the end of the input.
    std::optional<char32_t> readKey();

    /// The characters of the next key press as they are, not decoded into a key.
    std::u32string readVerbatim();

    /// How long to wait for the rest of an escape sequence after the `Esc` character, to tell the `Esc` key
    /// from the keys that send such a sequence. Zero: the `Esc` character always begins a sequence.
    void setEscapeDelay(int milliseconds) { escape_delay_ms = milliseconds; }

    /// Makes this terminal receive the notifications about a change of the window size (`SIGWINCH`).
    /// A signal belongs to the process, so it is for the terminal of the process, and only one terminal
    /// may have it. The others find out about a new size when they draw the line the next time.
    void installWindowChangeHandler();

private:
    int readByte(int timeout_ms);
    std::optional<char32_t> readControlSequence(char32_t modifiers);
    std::optional<char32_t> readSingleShiftSequence(char32_t modifiers);
    void flushFrame();

    const int in_fd;
    const int out_fd;
    const int err_fd;

    struct termios original_mode {};
    struct termios raw_mode {};
    bool raw_mode_enabled = false;

    int escape_delay_ms = 0;

    /// The bytes of a UTF-8 sequence that is not read to its end yet.
    UInt8 pending_sequence[4] {};
    size_t pending_sequence_size = 0;
    size_t pending_sequence_expected_size = 0;

    std::string frame;
    size_t frame_depth = 0;
    bool write_failed = false;

    LazyPipeFDs window_change_pipe;
    bool window_change_handler_installed = false;
    struct sigaction original_window_change_action {};
};

}
