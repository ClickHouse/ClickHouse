#pragma once

#include <Formats/ChartData.h>
#include <Formats/FormatSettings.h>
#include <Processors/Chunk.h>
#include <Processors/Formats/IOutputFormat.h>


namespace DB
{

/** Draws the result of a query as a chart: lines, bars or points.
  *
  * The chart is written either as text for a terminal (Unicode characters, optionally colored with ANSI escape sequences)
  * or as a standalone SVG document. By default, it is the former if the output is a terminal, and the latter otherwise.
  *
  * What is drawn is described by the `chart_*` settings, and all of them have defaults that are derived from the result:
  * the first column is X, the numeric columns are the series, a string column splits the rows into series,
  * and the kind of the chart is chosen by the type of X.
  *
  * The format does not transform the data: grouping, sorting, filling of gaps and so on belong to the query.
  *
  * The whole result is kept in memory until the end, because the scales depend on all the values.
  */
class ChartOutputFormat final : public IOutputFormat
{
public:
    ChartOutputFormat(WriteBuffer & out_, SharedHeader header_, const FormatSettings & settings_);

    String getName() const override { return "Chart"; }

    /// Whether the chart is written as text for a terminal, as opposed to an image.
    static bool isUnicodeOutput(const FormatSettings & settings);

    /// The width of a chart written as text when `chart_text_width` is not set, for a terminal of `terminal_width`
    /// columns (0 if unknown). The client uses it when the server writes the chart for its terminal.
    static size_t getAutoTextWidth(size_t terminal_width);

    /// The height of a chart written as text when `chart_text_height` is not set, for a chart of `width` characters
    /// on a terminal of `terminal_height` lines (0 if unknown).
    static size_t getAutoTextHeight(size_t width, size_t terminal_height);

    /// A chart of a part of the result would be misleading, so nothing is drawn if the query has failed.
    void setException(const String & /*exception_message*/) override { failed = true; }

private:
    void consume(Chunk chunk) override;
    void finalizeImpl() override;
    void resetFormatterImpl() override;

    const FormatSettings format_settings;
    const ChartColumns columns;
    const bool unicode;

    /// Of the representation that is written: in characters and lines for the text, in pixels for the image.
    size_t width = 0;
    size_t height = 0;
    bool auto_height = false;

    VectorWithMemoryTracking<Chunk> chunks;
    size_t num_rows = 0;

    /// The query or the format itself has thrown an exception: the format is finalized after that, but draws nothing.
    bool failed = false;
};

}
