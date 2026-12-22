#pragma once

#include <Client/MessageWriteBuffer.h>
#include <Client/TerminalMarkdownRenderer.h>
#include <Common/TerminalSize.h>
#include <Common/UTF8Helpers.h>
#include <IO/Operators.h>
#include <base/types.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <optional>
#include <string>
#include <thread>

namespace DB
{

/// Terminal rendering of the AI agent activity: the model's commentary ("thoughts"),
/// tool calls and their results, and a thinking animation while a model response
/// is being generated. Queries the agent runs are displayed elsewhere, through the
/// normal query output path of the client.
class AIAgentDisplay
{
public:
    /// `terminal_fd` is the descriptor that `output_stream_` writes to when it is a terminal, and -1 otherwise.
    /// The thinking animation is written to it by a thread of its own, through a buffer of its own,
    /// because `output_stream_` is not synchronized. Without the descriptor there is no animation.
    AIAgentDisplay(WriteBuffer & output_stream_, bool use_colors_, int terminal_fd)
        : output_stream(output_stream_), use_colors(use_colors_)
    {
        /// The animation needs \r rewriting, which only makes sense on a terminal.
        /// The buffer is made here and not by the thread: an exception that leaves a thread terminates the process.
        if (use_colors && terminal_fd >= 0)
            animation.emplace(terminal_fd);
    }

    ~AIAgentDisplay()
    {
        stopThinking();
    }

    /// `step_number` (1-based, 0 = unknown) is the agent step this call belongs to. The indicator
    /// shows it together with the elapsed seconds so the animation reflects the turn's progress
    /// (a new step, and time ticking) rather than an identical dot loop - the model call itself is
    /// blocking and non-streaming, so this is the only live signal available during it.
    void startThinking(size_t step_number = 0)
    {
        stopThinking();

        if (!animation)
            return;

        thinking_active = true;
        thinking_thread = std::thread(
            [this, step_number]
            {
                /// Only this thread writes to the buffer while it runs.
                /// Every frame is flushed at once, so it is a single `write` to the terminal.
                WriteBuffer & frame = *animation;
                const auto start = std::chrono::steady_clock::now();
                size_t dot_count = 0;
                while (thinking_active)
                {
                    const Int64 elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                        std::chrono::steady_clock::now() - start).count();
                    frame << "\r\033[K\033[36m✧ thinking";
                    if (step_number > 0)
                        frame << " · step " << step_number;
                    /// The trailing dots animate; keeping them last means the step/elapsed text
                    /// before them does not shift as their count changes.
                    frame << " · " << elapsed << "s" << std::string(dot_count, '.') << "\033[0m" << flush;
                    std::this_thread::sleep_for(std::chrono::milliseconds(400));
                    dot_count = (dot_count + 1) % 4;
                }
                frame << "\r\033[K" << flush;
            });
    }

    void stopThinking()
    {
        if (thinking_active.exchange(false))
        {
            if (thinking_thread.joinable())
                thinking_thread.join();
        }
    }

    /// The model's commentary. Intermediate thoughts (between tool calls) are dimmed;
    /// the final answer is rendered as Markdown (the format the model writes in) when the
    /// output is a terminal, and printed raw otherwise.
    void showAssistantText(const std::string & text, bool final)
    {
        if (text.empty())
            return;
        const std::string safe = sanitizeForTerminal(text);
        if (!use_colors)
            output_stream << safe;
        else if (final)
        {
            /// The final answer is a Markdown document: it is rendered with the same renderer
            /// the `help` command uses for the embedded documentation, word-wrapped to the
            /// terminal width.
            TerminalMarkdownRenderer renderer;
            try
            {
                const uint16_t detected_width = getTerminalWidth();
                if (detected_width >= 20)
                    renderer.width = detected_width;
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Ok: if the terminal width cannot be determined, the default is used.
            }
            String rendered = renderer.render(safe);
            /// `render` ends with a newline of its own; the common one is appended below.
            if (rendered.ends_with('\n'))
                rendered.pop_back();
            output_stream << rendered;
        }
        else
            output_stream << "\033[2m" << safe << "\033[0m";
        output_stream << "\n" << flush;
    }

    void showToolCall(const std::string & tool_name, const std::string & args_summary)
    {
        if (use_colors)
            output_stream << "\033[33m";
        output_stream << "⚙ " << sanitizeForTerminal(tool_name);
        if (!args_summary.empty())
            output_stream << " " << sanitizeForTerminal(args_summary);
        if (use_colors)
            output_stream << "\033[0m";
        output_stream << "\n" << flush;
    }

    void showToolResult(bool success, const std::string & summary)
    {
        if (use_colors)
            output_stream << (success ? "\033[2;32m" : "\033[2;31m");
        output_stream << (success ? "  ✓ " : "  ✗ ") << oneLine(sanitizeForTerminal(summary));
        if (use_colors)
            output_stream << "\033[0m";
        output_stream << "\n" << flush;
    }

    void showError(const std::string & message)
    {
        if (use_colors)
            output_stream << "\033[31m";
        output_stream << "AI agent error: " << sanitizeForTerminal(message);
        if (use_colors)
            output_stream << "\033[0m";
        output_stream << "\n" << flush;
    }

    /// The model's output (and everything derived from it, like tool names or error messages
    /// quoting it) is untrusted: a prompt-injected response could carry raw ANSI/OSC escape
    /// sequences taking control of the user's terminal (clipboard writes, cursor movement,
    /// prompt spoofing). Drop all control characters except newlines and tabs; the display
    /// adds its own formatting escapes on top of the sanitized text. Besides the C0 controls
    /// and DEL, the C1 controls U+0080..U+009F (UTF-8 `C2 80`..`C2 9F`) are dropped as well:
    /// on terminals that honor them, `U+009B`/`U+009D` open CSI/OSC sequences without any ESC
    /// byte. Of the bytes above ASCII only a well-formed UTF-8 sequence is kept, as the character
    /// it is. A byte that is not a part of one is dropped: a stray byte of 0x80..0x9F could be
    /// taken for a C1 control by an 8-bit terminal, and a lead byte with the wrong bytes after it
    /// could be the start of an overlong form, which spells a C1 control in three or four bytes
    /// for a decoder that accepts such forms (`E0 82 9B` for `U+009B`). The bytes after a
    /// dropped lead byte are looked at on their own.
    static std::string sanitizeForTerminal(const std::string & text)
    {
        std::string result;
        result.reserve(text.size());
        const auto * bytes = reinterpret_cast<const UInt8 *>(text.data());
        const size_t size = text.size();
        size_t i = 0;
        while (i < size)
        {
            const UInt8 byte = bytes[i];
            if (byte < 0x80)
            {
                if (byte == '\n' || byte == '\t' || (byte >= 0x20 && byte != 0x7F))
                    result += text[i];
                ++i;
                continue;
            }

            /// No overlong form, no surrogate, nothing above U+10FFFF, and all of its bytes there.
            const size_t length = UTF8::seqLength(byte);
            if (length < 2 || length > size - i || !UTF8::isLegalSequence(bytes + i, length))
            {
                ++i;
                continue;
            }

            const bool is_c1_control = byte == 0xC2 && bytes[i + 1] <= 0x9F;
            if (!is_c1_control)
                result.append(text, i, length);
            i += length;
        }
        return result;
    }

    /// Whether `text` goes to a terminal as it is: `sanitizeForTerminal` would drop nothing of it.
    static bool isSafeForTerminal(const std::string & text) { return sanitizeForTerminal(text) == text; }

    void showNotice(const std::string & message)
    {
        if (use_colors)
            output_stream << "\033[36m";
        output_stream << message;
        if (use_colors)
            output_stream << "\033[0m";
        output_stream << "\n" << flush;
    }

private:
    /// Single line, truncated: tool results can be screens of text, and their full content
    /// is for the model; the user only needs a hint of what happened.
    static std::string oneLine(std::string text)
    {
        static constexpr size_t max_length = 120;
        std::replace(text.begin(), text.end(), '\n', ' ');
        if (text.size() > max_length)
        {
            text.resize(max_length);
            text += "…";
        }
        return text;
    }

    WriteBuffer & output_stream;
    bool use_colors;
    /// For the thinking animation, if there is a terminal to show it on.
    std::optional<MessageWriteBuffer> animation;
    std::atomic<bool> thinking_active{false};
    std::thread thinking_thread;
};

}
