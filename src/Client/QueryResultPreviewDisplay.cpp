#include <Client/QueryResultPreviewDisplay.h>

#include <Common/TerminalSize.h>
#include <Common/UTF8Helpers.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromFileDescriptor.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/IOutputFormat.h>

#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/split.hpp>
#include <fmt/format.h>

namespace DB
{

namespace Setting
{
    extern const SettingsString output_format_pretty_grid_charset;
}

namespace
{
    constexpr std::string_view CLEAR_TO_END_OF_LINE = "\033[K";
    constexpr std::string_view CLEAR_TO_END_OF_SCREEN = "\033[0J";
    constexpr std::string_view HIDE_CURSOR = "\033[?25l";
    constexpr std::string_view SHOW_CURSOR = "\033[?25h";
    constexpr std::string_view MUTED_COLOR = "\033[90m";
    constexpr std::string_view RESET_COLOR = "\033[0m";

    std::string moveUpNLines(size_t n)
    {
        return fmt::format("\033[{}A", n);
    }

    std::string moveDownNLines(size_t n)
    {
        return fmt::format("\033[{}B", n);
    }

    /// Whether the lines can be painted below the progress bar without wrapping or scrolling: either
    /// would break the cursor arithmetic.
    bool fitsTerminal(const std::vector<std::string> & lines, size_t terminal_width, size_t terminal_height)
    {
        if (terminal_width == 0 || terminal_height < 8 || lines.size() + 3 > terminal_height)
            return false;

        for (const auto & line : lines)
            if (UTF8::computeWidth(reinterpret_cast<const UInt8 *>(line.data()), line.size()) > terminal_width)
                return false;

        return true;
    }
}

bool QueryResultPreviewDisplay::setPreview(const Block & block, ContextPtr context, bool as_chart)
{
    auto [terminal_width, terminal_height] = getTerminalSize(in_fd, err_fd);
    if (terminal_width == 0 || terminal_height < 8)
        return false;

    auto format_settings = getFormatSettings(context);
    if (as_chart)
    {
        /// The chart of the intermediate result is drawn as the `Chart` format draws the result in
        /// the terminal: as a text of the width of the terminal, with the same roles of the columns,
        /// type and colors. The text of the format has no control characters of the values (see
        /// `sanitizeChartText`), so the only escape sequences in it are the colors of the format.
        format_settings.is_writing_to_terminal = true;
        format_settings.chart.output = FormatSettings::ChartOutput::Unicode;
        /// As for the result (see `ClientBase::initOutputFormat`): a terminal that is not in UTF-8
        /// gets the chart of ASCII characters, unless the charset is chosen explicitly.
        if (!context->getSettingsRef()[Setting::output_format_pretty_grid_charset].changed && !terminalSupportsUTF8())
            format_settings.pretty.charset = FormatSettings::Pretty::Charset::ASCII;
        /// The preview must fit under the progress bar without wrapping the lines and without scrolling
        /// the terminal, so a chart of a size that is set explicitly is drawn smaller if it does not fit.
        if (format_settings.chart.text_width >= terminal_width)
            format_settings.chart.text_width = terminal_width - 1;
        format_settings.chart.max_text_height = terminal_height - 3;
    }
    else
    {
        format_settings.is_writing_to_terminal = false;
        format_settings.pretty.color = 0;
        format_settings.pretty.glue_chunks = 0;
        format_settings.pretty.squash_consecutive_ms = 0;
        format_settings.pretty.fallback_to_vertical = false;
        format_settings.pretty.multiline_fields = false;
        format_settings.pretty.display_footer_column_names = 0;
        /// The control characters of the values and the names are made visible, whatever the setting is:
        /// a control character or an escape sequence that moves the cursor would break the cursor arithmetic
        /// of the preview. A complete SGR sequence is kept, as it only sets the colors and takes no width.
        format_settings.pretty.display_control_characters = true;
        /// The preview must fit under the progress bar without scrolling the terminal.
        format_settings.pretty.max_rows = terminal_height - 7;
        format_settings.pretty.max_value_width = std::min<UInt64>(format_settings.pretty.max_value_width, terminal_width);
    }

    /// Interactive `clickhouse-local` delivers the preview columns as they are, e.g. `ColumnConst` for a
    /// constant projection, while the output format expects full columns, as for the result in `ClientBase::onData`.
    Block materialized = materializeBlock(block);

    WriteBufferFromOwnString out;
    auto output_format = FormatFactory::instance().getOutputFormat(
        as_chart ? "Chart" : "PrettyCompactNoEscapes", out, materialized.cloneEmpty(), context, format_settings);
    output_format->write(materialized);
    output_format->finalize();

    std::vector<std::string> new_lines;
    boost::split(new_lines, out.str(), [](char c) { return c == '\n'; });
    while (!new_lines.empty() && new_lines.back().empty())
        new_lines.pop_back();

    /// The series of a chart keep their colors, and the rest of it is muted, as a table is (see
    /// `writePreview`): the muted color is set again wherever the format has reset the colors.
    if (as_chart)
        for (auto & line : new_lines)
            boost::replace_all(line, RESET_COLOR, fmt::format("{}{}", RESET_COLOR, MUTED_COLOR));

    if (!fitsTerminal(new_lines, terminal_width, terminal_height))
        return false;

    std::lock_guard lock(mutex);
    lines = std::move(new_lines);
    painted_is_current = false;
    return true;
}

void QueryResultPreviewDisplay::writePreview(WriteBufferFromFileDescriptor & message, std::unique_lock<std::mutex> &)
{
    std::lock_guard lock(mutex);
    if (lines.empty())
        return;

    /// The terminal is gone (a write into it has failed): nothing can be painted anymore.
    if (message.isCanceled())
    {
        painted_lines = 0;
        painted_is_current = false;
        return;
    }

    /// The terminal may have been resized since the preview was rendered (a repaint after
    /// `ProfileEvents` replays the cached lines). A frame that no longer fits is dropped, and the
    /// band below the progress bar is erased, as the frame is not to be shown until the next preview.
    auto [terminal_width, terminal_height] = getTerminalSize(in_fd, err_fd);
    if (!fitsTerminal(lines, terminal_width, terminal_height))
    {
        lines.clear();
        clearPaintedLines(message);
        return;
    }

    message << HIDE_CURSOR;

    for (const auto & line : lines)
        message << "\n" << MUTED_COLOR << line << RESET_COLOR << CLEAR_TO_END_OF_LINE;

    message << CLEAR_TO_END_OF_SCREEN << moveUpNLines(lines.size());
    message.next();

    painted_lines = lines.size();
    painted_is_current = true;
    painted_terminal_size = {terminal_width, terminal_height};
}

bool QueryResultPreviewDisplay::isOnScreen() const
{
    std::lock_guard lock(mutex);
    return painted_is_current && painted_lines != 0 && getTerminalSize(in_fd, err_fd) == painted_terminal_size;
}

void QueryResultPreviewDisplay::clearPreviewOutput(WriteBufferFromFileDescriptor & message, std::unique_lock<std::mutex> &)
{
    std::lock_guard lock(mutex);
    clearPaintedLines(message);
}

void QueryResultPreviewDisplay::clearPaintedLines(WriteBufferFromFileDescriptor & message)
{
    if (painted_lines == 0)
        return;

    /// Forget the painted lines before writing: if the write fails, or the terminal is already gone
    /// (a write into it has failed before, and the buffer takes no more writes), there is nothing to
    /// erase anymore.
    painted_lines = 0;
    painted_is_current = false;
    if (message.isCanceled())
        return;

    /// The cursor sits on the anchor (progress bar) line, and the preview occupies the
    /// `painted_lines` lines below it. Erase from the first of those lines, so that the anchor line
    /// itself - the progress bar - survives: erasing it as well would blank the progress bar until
    /// the next `Progress` or `ProfileEvents` update repaints it, which for an empty or
    /// unrenderable preview in the middle of a running query can take a while.
    message << moveDownNLines(1) << "\r" << CLEAR_TO_END_OF_SCREEN << moveUpNLines(1) << SHOW_CURSOR;
    message.next();
}

void QueryResultPreviewDisplay::markOverpainted()
{
    std::lock_guard lock(mutex);
    painted_lines = 0;
    painted_is_current = false;
}

void QueryResultPreviewDisplay::resetPreview()
{
    std::lock_guard lock(mutex);
    lines.clear();
    painted_lines = 0;
    painted_is_current = false;
}

}
