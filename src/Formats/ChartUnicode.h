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
  */
void renderChartUnicode(const ChartScene & scene, bool color, WriteBuffer & out);

/// The properties of the text for the layout of a chart, for the given size in characters.
ChartMetrics getChartMetricsUnicode(size_t width, size_t height, bool auto_height);

}
