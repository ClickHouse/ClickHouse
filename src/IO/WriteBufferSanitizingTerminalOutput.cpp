#include <IO/WriteBufferSanitizingTerminalOutput.h>

#include <IO/WriteBufferFromString.h>
#include <Common/isValidUTF8.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace
{

constexpr size_t buffer_size = 4096;

constexpr std::array<char, 3> replacement_character{static_cast<char>(0xEF), static_cast<char>(0xBF), static_cast<char>(0xBD)};

/// The UTF-8 encoding of the Unicode "Control Picture" of a C0 control or DEL: U+2400 + byte for
/// 0x00..0x1F, and U+2421 for DEL. All of them are `E2 90 (0x80 + code)`.
std::array<char, 3> controlPicture(unsigned char byte)
{
    const unsigned char code = byte == 0x7F ? 0x21 : byte;
    return {static_cast<char>(0xE2), static_cast<char>(0x90), static_cast<char>(0x80 + code)};
}

/// The length of the UTF-8 sequence that `byte` starts, or 0 if it cannot start one.
size_t sequenceLength(unsigned char byte)
{
    if (byte < 0x80)
        return 1;
    if (byte < 0xC2)
        return 0;
    if (byte < 0xE0)
        return 2;
    if (byte < 0xF0)
        return 3;
    if (byte < 0xF5)
        return 4;
    return 0;
}

bool isContinuation(unsigned char byte)
{
    return (byte & 0xC0) == 0x80;
}

bool isReplacedControl(unsigned char byte)
{
    return (byte < 0x20 && byte != '\n' && byte != '\t') || byte == 0x7F;
}

/// Writes `text` to `out` with the controls made visible. A sequence that the text ends in the
/// middle of is not written: the number of the bytes before it is returned, or the size of the
/// text if it does not end that way.
size_t writeSanitized(std::string_view text, WriteBuffer & out, bool keep_sgr)
{
    if (!needsSanitizingForTerminal(text))
    {
        out.write(text.data(), text.size());
        return text.size();
    }

    const char * const begin = text.data();
    const char * const end = begin + text.size();
    const char * run_begin = begin;
    const auto flush_run = [&](const char * pos)
    {
        if (pos != run_begin)
            out.write(run_begin, pos - run_begin);
    };

    const char * pos = begin;
    while (pos != end)
    {
        const auto byte = static_cast<unsigned char>(*pos);
        if (byte < 0x80)
        {
            if (byte == 0x1B && keep_sgr)
            {
                size_t sgr_size = 0;
                const auto sgr = UTF8::matchSGRSequence(reinterpret_cast<const UInt8 *>(pos), end - pos, sgr_size);
                if (sgr == UTF8::SGRSequence::Complete)
                {
                    pos += sgr_size;
                    continue;
                }
                if (sgr == UTF8::SGRSequence::Incomplete)
                {
                    /// The text ends before it is known whether this is an SGR sequence.
                    flush_run(pos);
                    return pos - begin;
                }
            }

            if (isReplacedControl(byte))
            {
                flush_run(pos);
                const auto picture = controlPicture(byte);
                out.write(picture.data(), picture.size());
                run_begin = pos + 1;
            }
            ++pos;
            continue;
        }

        const size_t length = sequenceLength(byte);
        size_t actual = 1;
        while (actual < length && pos + actual != end && isContinuation(static_cast<unsigned char>(pos[actual])))
            ++actual;

        if (length != 0 && actual < length && pos + actual == end)
        {
            /// The text ends in the middle of the sequence: it can be judged only with the rest of it.
            flush_run(pos);
            return pos - begin;
        }

        const bool is_c1_control = byte == 0xC2 && actual == 2 && static_cast<unsigned char>(pos[1]) <= 0x9F;

        /// A complete sequence of the right shape is still not UTF-8 when it is not the encoding of
        /// a code point: an overlong form (which can spell a C1 control in three or four bytes), a
        /// surrogate, or a value above U+10FFFF. The second byte tells: the two-byte overlong forms
        /// are excluded by `sequenceLength` already.
        bool is_not_code_point = false;
        if (length >= 3 && actual == length)
        {
            const auto second = static_cast<unsigned char>(pos[1]);
            is_not_code_point = (byte == 0xE0 && second < 0xA0) || (byte == 0xED && second > 0x9F)
                || (byte == 0xF0 && second < 0x90) || (byte == 0xF4 && second > 0x8F);
        }

        if (length == 0 || actual < length || is_c1_control || is_not_code_point)
        {
            /// A C1 control, a byte that cannot start a sequence (a stray continuation byte among
            /// them), a sequence cut short by a byte that does not continue it, or a sequence that
            /// does not encode a code point.
            flush_run(pos);
            out.write(replacement_character.data(), replacement_character.size());
            pos += actual;
            run_begin = pos;
            continue;
        }

        pos += actual;
    }
    flush_run(end);
    return text.size();
}

/// Writes a sequence that the text ends in the middle of, when nothing can complete it: an SGR
/// sequence that is not complete is not one, so only its `ESC` is replaced, and a part of a UTF-8
/// sequence is not UTF-8.
void writeIncompleteSequence(std::string_view sequence, WriteBuffer & out)
{
    if (sequence.empty())
        return;

    if (sequence.front() == '\x1b')
    {
        const auto picture = controlPicture(0x1B);
        out.write(picture.data(), picture.size());
        out.write(sequence.data() + 1, sequence.size() - 1);
    }
    else
    {
        out.write(replacement_character.data(), replacement_character.size());
    }
}

}

bool needsSanitizingForTerminal(std::string_view text)
{
    bool has_non_ascii = false;
    for (const char c : text)
    {
        const auto byte = static_cast<unsigned char>(c);
        if (isReplacedControl(byte))
            return true;
        has_non_ascii |= byte >= 0x80;
    }

    if (!has_non_ascii)
        return false;

    if (!UTF8::isValidUTF8(reinterpret_cast<const UInt8 *>(text.data()), text.size()))
        return true;

    /// In valid UTF-8, `C2` is followed by a continuation byte, and `C2 80`..`C2 9F` are the C1 controls.
    for (size_t pos = text.find('\xC2'); pos != std::string_view::npos; pos = text.find('\xC2', pos + 1))
        if (static_cast<unsigned char>(text[pos + 1]) <= 0x9F)
            return true;

    return false;
}

String sanitizeTerminalOutput(std::string_view text, bool keep_sgr)
{
    String result;
    {
        WriteBufferFromString out(result);
        /// Nothing follows the text, so a sequence that it ends in the middle of stays incomplete.
        const size_t written = writeSanitized(text, out, keep_sgr);
        writeIncompleteSequence(text.substr(written), out);
        out.finalize();
    }
    return result;
}

WriteBufferSanitizingTerminalOutput::WriteBufferSanitizingTerminalOutput(WriteBuffer & out_, bool keep_sgr_, bool flush_out_)
    : BufferWithOwnMemory<WriteBuffer>(buffer_size)
    , out(out_)
    , keep_sgr(keep_sgr_)
    , flush_out(flush_out_)
{
}

WriteBufferSanitizingTerminalOutput::~WriteBufferSanitizingTerminalOutput()
{
    if (!finalized && !canceled)
        cancel();
}

void WriteBufferSanitizingTerminalOutput::process(const char * begin, const char * end)
{
    const std::string_view chunk(begin, end - begin);
    const size_t written = writeSanitized(chunk, out, keep_sgr);
    if (written != chunk.size())
    {
        /// The chunk ends in the middle of a sequence: it is judged once the rest arrives. A UTF-8
        /// sequence is held back for at most 3 bytes, and an SGR sequence for less than its maximum size.
        chassert(chunk.size() - written <= sizeof(pending));
        std::copy(begin + written, end, pending);
        pending_size = chunk.size() - written;
    }
}

void WriteBufferSanitizingTerminalOutput::nextImpl()
{
    const char * const begin = working_buffer.begin();
    const char * const end = begin + offset();

    if (pending_size)
    {
        /// The held back sequence is judged together with the bytes that follow it.
        carry.assign(pending, pending_size);
        carry.append(begin, end);
        pending_size = 0;
        process(carry.data(), carry.data() + carry.size());
    }
    else
    {
        process(begin, end);
    }

    if (flush_out)
        out.next();
}

void WriteBufferSanitizingTerminalOutput::finalizeImpl()
{
    next();
    /// The output ended in the middle of a sequence.
    writeIncompleteSequence({pending, pending_size}, out);
    pending_size = 0;
    if (flush_out)
        out.next();
}

}
