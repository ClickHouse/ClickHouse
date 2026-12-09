#include <Formats/ChartColor.h>

#include <algorithm>
#include <cmath>


namespace DB
{

namespace
{

/// A tile with any data differs from an empty one at least that much.
constexpr Float64 MIN_STRENGTH = 0.15;

/// The intensity of the light of a component of a color, from 0 to 1, and back (the transfer function of sRGB).
Float64 toLinear(UInt8 component)
{
    Float64 value = component / 255.0;
    return value <= 0.04045 ? value / 12.92 : std::pow((value + 0.055) / 1.055, 2.4);
}

UInt8 fromLinear(Float64 value)
{
    value = std::clamp(value, 0.0, 1.0);
    Float64 encoded = value <= 0.0031308 ? value * 12.92 : 1.055 * std::pow(value, 1 / 2.4) - 0.055;
    return static_cast<UInt8>(std::lround(std::clamp(encoded, 0.0, 1.0) * 255));
}

}


Float64 getChartTileStrength(Float64 share)
{
    /// Also for NaN.
    if (!(share > 0))
        return 0;
    return MIN_STRENGTH + (1 - MIN_STRENGTH) * std::min(share, 1.0);
}

ChartTileColor mixChartTileColor(const Float32 * shares, size_t num_series, const ChartColor * palette, size_t palette_size)
{
    ChartTileColor res;

    /// The colors are mixed as lights are: otherwise the mix of two bright colors would be darker than each of them.
    Float64 red = 0;
    Float64 green = 0;
    Float64 blue = 0;
    Float64 total = 0;
    size_t num_present = 0;

    for (size_t i = 0; i < num_series; ++i)
    {
        auto share = static_cast<Float64>(shares[i]);
        if (!(share > 0))
            continue;

        const auto & color = palette[i % palette_size];
        red += share * toLinear(color.red);
        green += share * toLinear(color.green);
        blue += share * toLinear(color.blue);
        total += share;
        res.share = std::max(res.share, share);
        res.series = i;
        ++num_present;
    }

    if (num_present == 0)
        return res;

    res.pure = num_present == 1;
    res.color = res.pure
        ? palette[res.series % palette_size]
        : ChartColor{.red = fromLinear(red / total), .green = fromLinear(green / total), .blue = fromLinear(blue / total)};
    res.strength = getChartTileStrength(res.share);
    return res;
}

ChartColor blendChartColors(ChartColor from, ChartColor to, Float64 position)
{
    position = std::clamp(position, 0.0, 1.0);
    auto blend = [&](UInt8 a, UInt8 b)
    {
        return static_cast<UInt8>(std::lround(a + (static_cast<Float64>(b) - a) * position));
    };
    return {.red = blend(from.red, to.red), .green = blend(from.green, to.green), .blue = blend(from.blue, to.blue)};
}

}
