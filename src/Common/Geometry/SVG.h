#pragma once

#include <Common/Geometry/Types.h>

#include <string_view>

/** Writing of geometries as elements of Scalable Vector Graphics (SVG).
  *
  * The text is the same as the one that Boost.Geometry (`boost::geometry::svg`) writes to a stream with the default formatting:
  *
  * - a point:    `<circle cx="x" cy="y" r="5" style="STYLE"/>`
  * - a line:     `<polyline points="x,y x,y x,y" style="STYLE;fill:none"/>`
  * - a ring:     `<polygon points="x,y x,y x,y" style="STYLE"/>`
  * - a polygon:  `<g fill-rule="evenodd"><path d="M x,y L x,y L x,yM x,y L x,y L x,y z " style="STYLE"/></g>`,
  *               where every ring starts with `M` (there is no space before the `M` of an interior ring);
  * - a multi-geometry: the elements of its members one after another, each with the style, and nothing if it has no members.
  *
  * A geometry without points is written too: `<polyline points="" style=";fill:none"/>`.
  *
  * The coordinates are written as they are (no correction of the rings, no transformation), with 6 significant digits
  * in the form of the `%g` format of `printf`: `0.5`, `-0`, `123457`, `1.23457e+06`, `1e-05`, `inf`, `-nan`.
  * The style is written as it is, without escaping.
  */

namespace DB::Geo
{

/// Appends the elements of the geometry to `out`.
void writeSVG(const Point & point, std::string_view style, String & out);
void writeSVG(const MultiPoint & multi_point, std::string_view style, String & out);
void writeSVG(const LineString & line_string, std::string_view style, String & out);
void writeSVG(const MultiLineString & multi_line_string, std::string_view style, String & out);
void writeSVG(const Ring & ring, std::string_view style, String & out);
void writeSVG(const Polygon & polygon, std::string_view style, String & out);
void writeSVG(const MultiPolygon & multi_polygon, std::string_view style, String & out);

/// Appends the number in the form an output stream gives it by default (the `%g` format of `printf` with 6 significant digits).
/// This is the form of the coordinates above, and of the points in the messages of the validity check.
void writeNumberAsStream(Float64 value, String & out);

}
