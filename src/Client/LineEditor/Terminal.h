#pragma once

#include <Client/LineEditor/Unicode.h>
#include <base/types.h>

#include <optional>
#include <string>
#include <string_view>

#if !defined(OS_WINDOWS)
#include <Common/PipeFDs.h>

#include <signal.h>
#include <termios.h>
#endif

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
///
/// On Windows the terminal is a console: the descriptors are the ones of its input buffer and of its screen buffer.
/// The console is asked to work as a terminal does (`ENABLE_VIRTUAL_TERMINAL_INPUT` for the keys,
/// `ENABLE_VIRTUAL_TERMINAL_PROCESSING`, which the program sets at startup, and `DISABLE_NEWLINE_AUTO_RETURN`
/// for the output), so everything here except the reading of the input and the mode is the same code.
/// The input of a console is a queue of records, and they are taken from it one at a time as well.
class Terminal
{
public:
    Terminal(int in_fd_, int out_fd_, int err_fd_);
    ~Terminal();

    Terminal(const Terminal &) = delete;
    Terminal & operator=(const Terminal &) = delete;

    [[nodiscard]] bool isInputInteractive() const;
    [[nodiscard]] bool isOutputInteractive() const;

    /// Whether a line can be edited on this terminal: it understands the control sequences that the line is drawn
    /// with, and gives the keys one by one. If not, a line is read the way the terminal itself lets to enter it.
    [[nodiscard]] bool supportsEditing() const;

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
    void write(TextView text);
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
    std::optional<UInt32> readCharacter(int timeout_ms = -1);

    /// The next key press, as a code of `Key`, or nothing at the end of the input.
    std::optional<UInt32> readKey();

    /// The characters of the next key press as they are, not decoded into a key.
    Text readVerbatim();

    /// How long to wait for the rest of an escape sequence after the `Esc` character, to tell the `Esc` key
    /// from the keys that send such a sequence. Zero: the `Esc` character always begins a sequence.
    void setEscapeDelay(int milliseconds) { escape_delay_ms = milliseconds; }

    /// Makes this terminal receive the notifications about a change of the window size (`SIGWINCH`).
    /// A signal belongs to the process, so it is for the terminal of the process, and only one terminal
    /// may have it. The others find out about a new size when they draw the line the next time.
    /// A console of Windows tells about it in its input, so there is nothing to install there.
    void installWindowChangeHandler();

    /// Queues bytes to be read as if they were typed, ahead of the terminal's own input: the
    /// background-job capture replays them into the line being edited. Only complete characters
    /// and escape sequences may be queued; a partial one is held back by the caller.
    void pushPendingInput(std::string_view bytes);

    /// Whether bytes queued by `pushPendingInput` have not been read yet.
    [[nodiscard]] bool hasPendingInput() const { return pending_input_pos < pending_input.size(); }

#if defined(OS_WINDOWS)
    /// Reads a line that the console itself has let to enter and to edit, when the line is not edited here.
    /// A narrow read of a console does not give UTF-8, even with the input code page set to it: on older
    /// versions of Windows 10 the characters outside of ASCII come as zero bytes, so `std::getline` on
    /// `std::cin` is not a way to read it. The characters are taken as UTF-16 and converted (`platformRead`).
    /// Returns false at the end of the input.
    bool readLineFromConsole(std::string & line);
#endif

private:
#if !defined(OS_WINDOWS)
    int readByte(int timeout_ms);
#endif
    std::optional<UInt32> readControlSequence(UInt32 modifiers);
    std::optional<UInt32> readSingleShiftSequence(UInt32 modifiers);
    void flushFrame();
    [[nodiscard]] bool writeOutput(std::string_view data) const;

    const int in_fd;
    const int out_fd;

    /// Bytes queued by `pushPendingInput`, read before the terminal's own input.
    std::string pending_input;
    size_t pending_input_pos = 0;
    const int err_fd;

#if defined(OS_WINDOWS)
    /// The modes of the input buffer of the console: the one it had, and the one it has while a line is edited.
    UInt32 original_mode = 0;
    UInt32 raw_mode = 0;
    /// The same for its screen buffer.
    UInt32 original_output_mode = 0;
    UInt32 raw_output_mode = 0;

    /// A record of the input says how many times its key was pressed: the presses that are not returned yet.
    UInt32 repeated_character = 0;
    size_t repeated_character_count = 0;
    /// The first half of a character that the console gives in two records.
    UInt32 pending_high_surrogate = 0;
    /// The size of the window has changed, as a record of the input that was read on the way to a key has told.
    bool window_change_pending = false;
#else
    struct termios original_mode {};
    struct termios raw_mode {};

    /// The bytes of a UTF-8 sequence that is not read to its end yet.
    UInt8 pending_sequence[4] {};
    size_t pending_sequence_size = 0;
    size_t pending_sequence_expected_size = 0;

    LazyPipeFDs window_change_pipe;
    bool window_change_handler_installed = false;
    struct sigaction original_window_change_action {};
#endif
    bool raw_mode_enabled = false;

    int escape_delay_ms = 0;

    std::string frame;
    size_t frame_depth = 0;
    bool write_failed = false;
};

}
