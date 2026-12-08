#pragma once

#include <IO/BufferWithOwnMemory.h>
#include <IO/WriteBuffer.h>
#include <Common/UTF8Helpers.h>

#include <string_view>

namespace DB
{

/// Forwards everything written to it to the underlying buffer with the bytes a terminal would
/// interpret as controls made visible, so that the output cannot take control of the terminal
/// (clear the screen, move the cursor, spoof the prompt, write to the clipboard).
///
/// The C0 controls except the line feed and the tab, `ESC` among them, and DEL are replaced with
/// their Unicode "Control Pictures" (U+2400..U+2421). The C1 controls U+0080..U+009F (UTF-8
/// `C2 80`..`C2 9F`), which open CSI/OSC sequences without any `ESC` on the terminals that honor
/// them, and stray bytes that are not a part of a valid UTF-8 sequence, which an 8-bit terminal
/// could read as C1 controls, are replaced with U+FFFD. This is the streaming counterpart of
/// `AIAgentDisplay::sanitizeForTerminal`: a multi-byte sequence split between two chunks is held
/// back until it is complete.
///
/// With `keep_sgr`, a complete SGR sequence (see `UTF8::matchSGRSequence`) is written as is, and
/// any other `ESC` is replaced alone, the bytes after it being text. The `Pretty*` and `Vertical`
/// formats use it for `output_format_pretty_display_control_characters`.
///
/// Without it, nothing is kept. That is for the output of the queries the AI agent of the client
/// runs without asking the user: their result is chosen by the model, which can be prompt-injected
/// through the data it reads. The whole output of a format goes through it, unless the format
/// sanitizes the data by itself (see `FormatSettings::sanitize_data_for_terminal`).
class WriteBufferSanitizingTerminalOutput final : public BufferWithOwnMemory<WriteBuffer>
{
public:
    /// Without `flush_out_`, the underlying buffer is not flushed after every chunk: for a buffer per value.
    explicit WriteBufferSanitizingTerminalOutput(WriteBuffer & out_, bool keep_sgr_ = false, bool flush_out_ = true);
    ~WriteBufferSanitizingTerminalOutput() override;

private:
    void nextImpl() override;
    void finalizeImpl() override;

    void process(const char * begin, const char * end);

    WriteBuffer & out;
    const bool keep_sgr;
    const bool flush_out;

    /// The beginning of a multi-byte sequence or of an SGR sequence that the last chunk ended in
    /// the middle of.
    char pending[UTF8::max_sgr_sequence_size]{};
    size_t pending_size = 0;
    /// The pending bytes followed by the next chunk.
    String carry;
};

/// The same for a text that is complete: what `WriteBufferSanitizingTerminalOutput` writes when
/// `text` is all that is written to it.
String sanitizeTerminalOutput(std::string_view text, bool keep_sgr = false);

/// False if both modes keep `text` as it is: it has no C0 control except the tab and the line feed,
/// no DEL, no C1 control and no byte that is not UTF-8.
bool needsSanitizingForTerminal(std::string_view text);

}
