#pragma once

#include <Common/Geometry/Buffer.h>
#include <Common/Geometry/BufferCurves.h>
#include <Common/Geometry/BufferPolygons.h>
#include <Common/Geometry/Geometry.h>
#include <Common/Geometry/Noding.h>
#include <Common/Geometry/NodingIndex.h>
#include <Common/Geometry/Polygonize.h>
#include <Common/Geometry/TopologyGraph.h>
#include <Common/Geometry/TopologyOverlay.h>
#include <Common/Geometry/Types.h>

/// The state of `BufferEngine`: the internals of `Buffer.h`.

namespace DB::Geo
{

struct BufferEngine::Impl
{
    BufferDetail::CurveBuilder curve_builder;
    OverlayEngine overlay;
    Noder noder;
    BufferDetail::PolygonAssembler assembler;

    /// The raw curves of the buffer. The tag of a curve is 1 if the buffer is on its right, and 0 if on its left.
    SegmentStrings curves;
    SegmentStrings noded;
    /// The curves on the integers of the grid of a reduced precision.
    SegmentStrings scaled_curves;

    /// A ring with its closing point, and a line or a ring without repeated points.
    Vector<Point> closed_ring;
    Vector<Point> clean_points;

    Vector<Box> boxes;
    PackedBoxTree box_tree;
    Vector<UInt32> order;

    /// For the buffer on a single side (`BufferSingleSided.cpp`): the element whose buffer is being built, its lines,
    /// the rings of the buffer as lines, the union of both and the faces of the union.
    const GeometryView * side_element = nullptr;
    Geometry side_lines;
    Geometry side_boundary;
    Geometry side_union;
    Vector<Geometry> side_faces;
    Vector<Part> side_parts;
    Vector<Part> side_other_parts;
    SegmentStrings side_strings;
    SegmentStrings side_noded;
    PolygonizeWorkspace polygonizer;
    Vector<Geometry> element_results;
    Vector<Vector<Part>> element_parts;
    Vector<GeometryView> element_views;

    /// For the offset curves (`BufferOffsetCurve.cpp`): the buffer of a line, the raw offset curve of the line,
    /// the positions of the segments of a ring of the buffer along the raw curve (-1: the segment is not on it),
    /// an index of the segments of the ring, and the sections of the rings that make the offset curve.
    struct Section
    {
        /// The position of the first segment of the section along the raw curve.
        Float64 location = 0;
        /// The points of the section are `section_points[begin, end)`.
        size_t begin = 0;
        size_t end = 0;
    };
    Geometry buffer_area;
    Vector<Point> raw_curve;
    Vector<Float64> raw_positions;
    Vector<Box> segment_boxes;
    PackedBoxTree segment_tree;
    Vector<UInt32> matched_segments;
    Vector<Section> sections;
    Vector<Point> section_points;
    Float64 match_distance = 0;

    Float64 distance = 0;
    /// The largest absolute value of the coordinates of the geometry.
    Float64 input_magnitude = 0;

    /// `BufferCurveSetBuilder` of JTS: the curves of all elements of the geometry, appended to `curves`.
    void addCurves(const GeometryView & geometry);
    void addPoint(const Point & point);
    void addLineString(PointsView line);
    void addPolygon(const Part * rings, size_t ring_count);
    void addPolygonRingSide(PointsView ring, Float64 offset_distance, int side, UInt32 clockwise_tag);
    void addLinearRingSides(PointsView ring);
    void addRingSide(PointsView ring, Float64 offset_distance, int side, UInt32 tag);
    void finishCurve(size_t start, UInt32 tag);

    PointsView closeRing(PointsView ring);
    PointsView clean(PointsView points);

    /// The polygons that the curves bound, as `ST_Buffer` returns them.
    void buildPolygons(const GeometryView & geometry, bool keep_largest, Geometry & result);
    bool tryConvexCurves(Geometry & result);
    bool assemble(Geometry & result);
    bool assembleWithReducedPrecision(const GeometryView & geometry, Geometry & result);

    /// `BufferSingleSided.cpp`.
    void bufferSingleSided(const GeometryView & geometry, Geometry & result);
    void bufferSideElement(const GeometryView & element, Geometry & result);
    bool selectSideFace(bool check_noding, Geometry & result);

    /// `BufferOffsetCurve.cpp`.
    void offsetCurve(const GeometryView & geometry, Float64 offset_distance, const BufferParameters & parameters, Geometry & result);
    void offsetCurveOfLine(const Part & line, Float64 offset_distance, Geometry & result);
    void addCurveSections(PointsView ring);
    void extractSections(PointsView ring, size_t start_index);
};

namespace BufferDetail
{

/// The number of the elements of a geometry, as PostGIS counts them (`ST_NumGeometries`).
size_t elementCount(const GeometryView & geometry);

/// Throws if a coordinate is not finite; returns the largest absolute value of the coordinates.
Float64 checkedMagnitude(const GeometryView & geometry);

/// The area of a polygon of an areal geometry, as PostGIS computes it.
Float64 polygonArea(const Geometry & geometry, size_t polygon);

/// Keeps the polygon with the largest area of a `MultiPolygon`.
void keepLargestPolygon(Geometry & result, Vector<Point> & buffer);

}

}
