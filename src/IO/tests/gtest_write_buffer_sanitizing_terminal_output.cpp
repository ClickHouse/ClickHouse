#include <gtest/gtest.h>

#include <IO/WriteBufferFromString.h>
#include <IO/WriteBufferSanitizingTerminalOutput.h>

using namespace DB;

namespace
{

/// Writes `input` through the sanitizing buffer, flushing it after each of the `splits` bytes, so
/// that a multi-byte sequence can be cut between two chunks.
String sanitize(std::string_view input, const std::vector<size_t> & splits = {}, bool keep_sgr = false)
{
    WriteBufferFromOwnString out;
    {
        WriteBufferSanitizingTerminalOutput sanitizing(out, keep_sgr);
        size_t written = 0;
        for (size_t split : splits)
        {
            sanitizing.write(input.data() + written, split - written);
            sanitizing.next();
            written = split;
        }
        sanitizing.write(input.data() + written, input.size() - written);
        sanitizing.finalize();
    }
    return out.str();
}

}

TEST(WriteBufferSanitizingTerminalOutput, ReplacesControls)
{
    /// `ESC` and `BEL` become their Control Pictures, the line feed and the tab stay.
    EXPECT_EQ(sanitize("a\x1b]52;c;U0VDUkVU\x07\tb\n"), "a␛]52;c;U0VDUkVU␇\tb\n");
    EXPECT_EQ(sanitize("\x7f"), "␡");
    /// The C1 control CSI, a stray continuation byte, a byte that cannot start a sequence, and a
    /// sequence cut short become U+FFFD.
    EXPECT_EQ(sanitize("\xc2\x9b" "31m"), "�31m");
    EXPECT_EQ(sanitize("\x9b" "31m"), "�31m");
    EXPECT_EQ(sanitize("\xff"), "�");
    EXPECT_EQ(sanitize("\xe2\x82x"), "�x");
    EXPECT_EQ(sanitize("\xe2\x82"), "�");
    /// Printable text, multi-byte characters among it, is kept as it is.
    EXPECT_EQ(sanitize("plain € text \U0001F600  "), "plain € text \U0001F600  ");
}

TEST(WriteBufferSanitizingTerminalOutput, ReplacesSequencesThatEncodeNoCodePoint)
{
    /// A sequence of the right shape that is not UTF-8: a decoder that is not strict reads the
    /// overlong forms below as the C1 controls CSI and OSC.
    EXPECT_EQ(sanitize("\xe0\x82\x9b" "31m"), "\xEF\xBF\xBD" "31m");
    EXPECT_EQ(sanitize("\xf0\x80\x82\x9d" "52;c"), "\xEF\xBF\xBD" "52;c");
    /// A surrogate and a value above U+10FFFF.
    EXPECT_EQ(sanitize("a\xed\xa0\x80z"), "a\xEF\xBF\xBDz");
    EXPECT_EQ(sanitize("a\xf4\x90\x80\x80z"), "a\xEF\xBF\xBDz");
    /// The first and the last code points of the same lead bytes are kept.
    EXPECT_EQ(sanitize("\xe0\xa0\x80\xed\x9f\xbf\xf0\x90\x80\x80\xf4\x8f\xbf\xbf"), "\xe0\xa0\x80\xed\x9f\xbf\xf0\x90\x80\x80\xf4\x8f\xbf\xbf");
    /// The same when the sequence is cut between two chunks.
    EXPECT_EQ(sanitize("\xe0\x82\x9b" "31m", {1}), "\xEF\xBF\xBD" "31m");
    EXPECT_EQ(sanitize("\xe0\x82\x9b" "31m", {2}), "\xEF\xBF\xBD" "31m");
}

TEST(WriteBufferSanitizingTerminalOutput, SequenceSplitBetweenChunks)
{
    /// Every split of the input gives the same output as the input written at once.
    const std::string input = "x\xc2\x9by€z\U0001F600\xe2\x82q\x1b[2J\xc3\xa9";
    const String expected = sanitize(input);
    EXPECT_EQ(expected, "x�y€z\U0001F600�q␛[2Jé");
    for (size_t split = 1; split < input.size(); ++split)
        EXPECT_EQ(sanitize(input, {split}), expected) << split;
    /// And so does a chunk per byte.
    std::vector<size_t> every_byte;
    for (size_t split = 1; split < input.size(); ++split)
        every_byte.push_back(split);
    EXPECT_EQ(sanitize(input, every_byte), expected);
}

TEST(WriteBufferSanitizingTerminalOutput, WholeString)
{
    /// The whole string gets what the buffer writes for it.
    for (const std::string_view input :
        {std::string_view{""},
         std::string_view{"plain text\twith a tab\nand a line feed"},
         std::string_view{"x\x1b[31my\x07z\x7f"},
         std::string_view{"a\xC2\x9B""31mb"},
         std::string_view{"a\x9B""b\xE0\x82\x9B""c\xED\xA0\x80""d\xF4\x90\x80\x80""e"},
         std::string_view{"é € 語 \U0001F600"},
         std::string_view{"\0x", 2}})
        EXPECT_EQ(sanitizeTerminalOutput(input), sanitize(input)) << input;

    EXPECT_EQ(sanitizeTerminalOutput("x\x1b[31my"), "x␛[31my");

    /// A sequence that the string ends in the middle of is not UTF-8: nothing can complete it.
    EXPECT_EQ(sanitizeTerminalOutput("a\xC2"), "a\xEF\xBF\xBD");
    EXPECT_EQ(sanitizeTerminalOutput("a\xE2\x82"), "a\xEF\xBF\xBD");
    EXPECT_EQ(sanitizeTerminalOutput("a\xF0\x9F\x98"), "a\xEF\xBF\xBD");
}

TEST(WriteBufferSanitizingTerminalOutput, KeepsSGR)
{
    const auto check = [](std::string_view input, std::string_view expected)
    {
        EXPECT_EQ(sanitize(input, {}, /*keep_sgr=*/ true), expected) << input;
        EXPECT_EQ(sanitizeTerminalOutput(input, /*keep_sgr=*/ true), expected) << input;
    };

    /// The colors, 256 colors and truecolor among them, the attributes, the underline style and the reset.
    check("\x1b[m\x1b[38;5;196mA\x1b[38;2;255;0;0;1;3;4;9mB\x1b[4:3mC\x1b[0m",
        "\x1b[m\x1b[38;5;196mA\x1b[38;2;255;0;0;1;3;4;9mB\x1b[4:3mC\x1b[0m");
    /// Any other `ESC` is replaced alone: CSI with another final byte or another parameter byte, OSC,
    /// a two-byte sequence, and a lone `ESC`, before an SGR sequence or at the end.
    check("\x1b[2J|\x1b[?25l|\x1b]0;t\x07|\x1b" "c|\x1b=|\x1b[>4;2m|\x1b[31;?m|\x1b\x1b[1mX\x1b[0m|\x1b",
        "␛[2J|␛[?25l|␛]0;t␇|␛c|␛=|␛[>4;2m|␛[31;?m|␛\x1b[1mX\x1b[0m|␛");
    /// An SGR sequence that the text ends in the middle of is not one.
    check("x\x1b[31", "x␛[31");
    /// The C1 controls, CSI and NEL, and the bytes that are not UTF-8 are replaced as without it.
    check("a\xc2\x9b" "2Jb\xc2\x85" "c", "a�2Jb�c");
    check("a\xff" "b\x9b" "c", "a�b�c");

    /// Without it, nothing is kept.
    EXPECT_EQ(sanitize("x\x1b[31my"), "x␛[31my");
    EXPECT_EQ(sanitizeTerminalOutput("x\x1b[31my"), "x␛[31my");
}

TEST(WriteBufferSanitizingTerminalOutput, SGRSizeLimit)
{
    const std::string longest = "\x1b[" + std::string(253, '1') + "m";
    const std::string too_long = "\x1b[" + std::string(254, '1') + "m";
    ASSERT_EQ(longest.size(), UTF8::max_sgr_sequence_size);

    const std::vector<std::vector<size_t>> all_splits{{}, {100}, {255}, {100, 255}};
    for (const auto & splits : all_splits)
    {
        EXPECT_EQ(sanitize(longest, splits, /*keep_sgr=*/ true), longest);
        EXPECT_EQ(sanitize(too_long, splits, /*keep_sgr=*/ true), "␛" + too_long.substr(1));
    }
    EXPECT_EQ(sanitizeTerminalOutput(longest, /*keep_sgr=*/ true), longest);
    EXPECT_EQ(sanitizeTerminalOutput(too_long, /*keep_sgr=*/ true), "␛" + too_long.substr(1));
}

TEST(WriteBufferSanitizingTerminalOutput, SGRSplitBetweenChunks)
{
    /// Every split of the input gives the same output as the input written at once.
    const std::string input = "x\x1b[38;2;1;2;3mA\x1b[0m\x1b[2J\xc2\x9b\x1b[31\xc3\xa9\x1b[1m\x1b";
    const String expected = sanitize(input, {}, /*keep_sgr=*/ true);
    EXPECT_EQ(expected, "x\x1b[38;2;1;2;3mA\x1b[0m␛[2J�␛[31é\x1b[1m␛");
    EXPECT_EQ(sanitizeTerminalOutput(input, /*keep_sgr=*/ true), expected);
    for (size_t split = 1; split < input.size(); ++split)
        EXPECT_EQ(sanitize(input, {split}, /*keep_sgr=*/ true), expected) << split;
    /// And so does a chunk per byte.
    std::vector<size_t> every_byte;
    for (size_t split = 1; split < input.size(); ++split)
        every_byte.push_back(split);
    EXPECT_EQ(sanitize(input, every_byte, /*keep_sgr=*/ true), expected);
}

TEST(WriteBufferSanitizingTerminalOutput, NoFlushPerValue)
{
    /// Without `flush_out`, the underlying buffer is written to, but never flushed.
    for (const bool flush_out : {false, true})
    {
        WriteBufferFromOwnString out;
        {
            WriteBufferSanitizingTerminalOutput sanitizing(out, /*keep_sgr=*/ true, flush_out);
            const std::string_view value = "a\x1b[31mb\x01";
            sanitizing.write(value.data(), value.size());
            sanitizing.finalize();
        }
        EXPECT_EQ(out.getFlushCount() != 0, flush_out);
        EXPECT_EQ(out.str(), "a\x1b[31mb␁");
    }
}
