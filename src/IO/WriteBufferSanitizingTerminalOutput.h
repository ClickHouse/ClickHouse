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
/// could read as C1 controls, are replaced with U+FFFD. A multi-byte sequence split between two
/// chunks is held back until it is complete.
///
/// A complete SGR sequence (see `UTF8::matchSGRSequence`) is written as is: it only sets the colors
/// and the style of the text. Any other `ESC` is replaced alone, the bytes after it being text.
///
/// It is a buffer for a value: the underlying buffer is written to, but not flushed.
class WriteBufferSanitizingTerminalOutput final : public BufferWithOwnMemory<WriteBuffer>
{
public:
    explicit WriteBufferSanitizingTerminalOutput(WriteBuffer & out_);
    ~WriteBufferSanitizingTerminalOutput() override;

private:
    void nextImpl() override;
    void finalizeImpl() override;

    void process(const char * begin, const char * end);

    WriteBuffer & out;

    /// The beginning of a UTF-8 or SGR sequence that the last chunk ended in the middle of.
    char pending[UTF8::max_sgr_sequence_size]{};
    size_t pending_size = 0;
    /// The pending bytes followed by the next chunk.
    String carry;
};

/// The same for a text that is complete: what `WriteBufferSanitizingTerminalOutput` writes when
/// `text` is all that is written to it.
String sanitizeTerminalOutput(std::string_view text);

/// False if `text` is kept as it is for sure: it is UTF-8 with no control except the tab and the line feed.
bool needsSanitizingForTerminal(std::string_view text);

}
