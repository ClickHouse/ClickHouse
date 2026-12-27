#pragma once

#include <base/types.h>

#include <cstddef>


namespace DB
{

struct ChartColor
{
    UInt8 red = 0;
    UInt8 green = 0;
    UInt8 blue = 0;

    bool operator==(const ChartColor &) const = default;
};

/// How a tile of a heatmap looks: the same for every representation, apart from the colors of the series.
struct ChartTileColor
{
    /// The mix of the colors of the series in proportion to their shares in the tile.
    ChartColor color;
    /// How strong the color is against the surface: from 0 for an empty tile to 1 for the tile with the largest share.
    /// A tile that is not empty is visible, however small its share is.
    Float64 strength = 0;
    /// The largest of the shares: the strength before it is made visible.
    Float64 share = 0;
    /// If the tile has a single series: the series.
    bool pure = false;
    size_t series = 0;
};

/// `shares` are the shares of every series in the tile, from 0 to 1. The colors of the palette repeat for more series.
ChartTileColor mixChartTileColor(const Float32 * shares, size_t num_series, const ChartColor * palette, size_t palette_size);

/// The strength of the color of a tile with the share.
Float64 getChartTileStrength(Float64 share);

/// The color at the `position` from 0 to 1 between two colors, as a display shows a translucent color over another one.
ChartColor blendChartColors(ChartColor from, ChartColor to, Float64 position);

}
