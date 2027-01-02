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

/// The bands grow darker on a light surface and lighter on a dark one.
/// The terminal uses the same colors as the dark theme of the image.
struct ChartBandColors
{
    static constexpr size_t count = 3;
    ChartColor positive[count];
    ChartColor negative[count];
};

constexpr ChartBandColors LIGHT_BANDS{
    .positive = {{0xa6, 0xd5, 0xfc}, {0x3f, 0x95, 0xe7}, {0x0c, 0x44, 0x99}},
    .negative = {{0xff, 0xce, 0x9f}, {0xf3, 0x80, 0x36}, {0xac, 0x37, 0x0d}}};

constexpr ChartBandColors DARK_BANDS{
    .positive = {{0x1e, 0x50, 0x84}, {0x32, 0x91, 0xe8}, {0xaa, 0xe0, 0xff}},
    .negative = {{0x8d, 0x3c, 0x19}, {0xef, 0x77, 0x30}, {0xff, 0xd0, 0x87}}};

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
