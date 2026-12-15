#pragma once

#include <Formats/ChartScene.h>


namespace DB
{

class WriteBuffer;

/** Draws a chart as a standalone SVG document.
  *
  * The document has no scripts and no external references. It can be shown as is, used as an image,
  * or inserted into an HTML page (an `svg` element is a valid fragment of HTML).
  * It follows the color scheme of the viewer (light or dark), and shows the values of the marks in tooltips.
  */
void renderChartSVG(const ChartScene & scene, WriteBuffer & out);

/// The properties of the image for the layout of a chart, for the given size in pixels.
/// `grid_size` is the number of tiles of a heatmap along the horizontal axis, or zero to choose it by the size of a tile.
ChartMetrics getChartMetricsSVG(size_t width, size_t height, bool auto_height, size_t grid_size);

}
