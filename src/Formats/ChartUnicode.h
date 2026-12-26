#pragma once

#include <Formats/ChartScene.h>


namespace DB
{

class WriteBuffer;

/** Draws a chart as text for a terminal with a monospace font.
  *
  * The scene is in character cells. Lines and points are made of the dots of Braille patterns, which gives
  * the resolution of two by four dots in every cell; bars are made of block elements, with the resolution
  * of one eighth of a cell along the bar.
  *
  * If `color` is set, the series are colored with ANSI escape sequences. Otherwise the output has no escape sequences.
  *
  * The tiles of a heatmap are spaces with a background of a 24-bit color. Without colors,
  * they are the block elements of different density: `░▒▓█`.
  *
  * If `ascii` is set, the chart is made of the characters of ASCII only (the texts from the data are left as they are):
  * the axes of `|`, `-` and `+`, the lines and the points of `.`, `'` and `:` with the resolution of one by two dots
  * in every cell, the bars of `#` with the resolution of a cell, and the tiles of a heatmap without colors of `.:-=+*#%@`.
  */
void renderChartUnicode(const ChartScene & scene, bool color, bool ascii, WriteBuffer & out);

/// The properties of the text for the layout of a chart, for the given size in characters.
/// `color` and `ascii` are the same as what the chart is drawn with.
ChartMetrics getChartMetricsUnicode(size_t width, size_t height, bool auto_height, bool color, bool ascii);

}
