#include <Client/LineEditor/Color.h>

#include <fmt/format.h>

#include <iterator>

namespace DB::LineEditor
{

void appendColorSequence(std::string & out, Color color)
{
    const UInt32 code = static_cast<UInt32>(color);
    const UInt32 foreground = code & 0xFFu;
    const UInt32 background = (code >> 8) & 0xFFu;
    const char * bold_attribute = (code & ColorFlags::BOLD) ? ";1" : "";
    const char * underline_attribute = (code & ColorFlags::UNDERLINE) ? ";4" : "";

    auto inserter = std::back_inserter(out);

    /// Every sequence starts with a reset of all attributes, so a color never inherits anything from the previous one.
    if (code & static_cast<UInt32>(Color::Default))
        fmt::format_to(inserter, "\033[0{}{}m", underline_attribute, bold_attribute);
    else if (foreground <= static_cast<UInt32>(Color::LightGray))
        fmt::format_to(inserter, "\033[0;22;3{}{}{}m", foreground, underline_attribute, bold_attribute);
    else if (foreground <= static_cast<UInt32>(Color::White))
        /// The bright colors of `aixterm` (90 to 97) belong to the basic set of 16 colors and virtually every
        /// terminal has them, also the ones whose `TERM` does not mention 256 colors. "Bold and dark" is not a
        /// substitute: modern terminals do not draw bold text as bright, so `Gray` (bold black) would be plain
        /// black, which is invisible on a dark background.
        fmt::format_to(inserter, "\033[0;9{}{}{}m", foreground - static_cast<UInt32>(Color::Gray), underline_attribute, bold_attribute);
    else
        fmt::format_to(inserter, "\033[0;38;5;{}{}{}m", foreground, underline_attribute, bold_attribute);

    if (!(code & ColorFlags::BACKGROUND_COLOR_SET))
        return;

    if (background <= static_cast<UInt32>(Color::LightGray))
        fmt::format_to(inserter, "\033[4{}m", background);
    else if (background <= static_cast<UInt32>(Color::White))
        fmt::format_to(inserter, "\033[10{}m", background - static_cast<UInt32>(Color::Gray));
    else
        fmt::format_to(inserter, "\033[48;5;{}m", background);
}

std::string colorSequence(Color color)
{
    std::string res;
    appendColorSequence(res, color);
    return res;
}

}
