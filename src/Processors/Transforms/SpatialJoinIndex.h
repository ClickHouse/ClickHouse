#pragma once

#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn_fwd.h>
#include <Core/ColumnWithTypeAndName.h>
#include <DataTypes/IDataType_fwd.h>
#include <Interpreters/ActionsDAG.h>

#include <limits>
#include <span>
#include <utility>

namespace DB
{

class ColumnArray;

/// Whether the function is a spatial predicate that a join can answer through a `SpatialJoinIndex`: it can only hold for
/// geometries with intersecting bounding boxes, and the boxes of both of its arguments can be computed from the native
/// geometry columns. An argument type the predicate rejects during execution is not supported, because skipping a pair of
/// rows by the boxes would hide the exception.
/// A user-defined function is supported if it is declared a spatial predicate and takes two native geometries.
bool isIndexableSpatialPredicate(const ActionsDAG::Node & node);

/// Whether the spatial predicate can hold for a geometry without a finite bounding box: an empty one, or a point with a
/// non-finite coordinate. The built-in predicates never do, and nothing is known about the user-defined ones.
bool canMatchGeometryWithoutBox(const ActionsDAG::Node & node);

/// An axis-aligned bounding box, boundaries included. The default value is empty and intersects nothing.
struct SpatialBox
{
    Float64 min_x = std::numeric_limits<Float64>::infinity();
    Float64 min_y = std::numeric_limits<Float64>::infinity();
    Float64 max_x = -std::numeric_limits<Float64>::infinity();
    Float64 max_y = -std::numeric_limits<Float64>::infinity();

    [[nodiscard]] bool empty() const { return min_x > max_x; }

    [[nodiscard]] bool intersects(const SpatialBox & other) const
    {
        return (min_x <= other.max_x) & (other.min_x <= max_x) & (min_y <= other.max_y) & (other.min_y <= max_y);
    }

    void extend(const SpatialBox & other);
};

using SpatialBoxes = VectorWithMemoryTracking<SpatialBox>;

/// The column of an input of a join with the geometries to match by their bounding boxes.
struct SpatialKeyColumn
{
    size_t position;
    /// See `canMatchGeometryWithoutBox`.
    bool can_match_without_box;
};

/// The bounding box of every row of a native geometry column: a tuple of two numbers, or up to three levels of arrays of
/// them. The box covers the points of every ring, holes included, and is slightly enlarged, because the predicates compare
/// coordinates with a tolerance. The box is unbounded for a ring or a polygon with a non-finite coordinate, so that the
/// predicate itself decides what to do with it. The box of an empty geometry and of a point with a non-finite coordinate is
/// also unbounded if `can_match_without_box`, and empty otherwise.
class SpatialBoxReader
{
public:
    SpatialBoxReader(const ColumnPtr & column, const DataTypePtr & type, const SpatialKeyColumn & key_);

    /// Replaces `boxes` with the boxes of the rows from `begin` to `end`.
    void read(size_t begin, size_t end, SpatialBoxes & boxes) const;

private:
    SpatialKeyColumn key;
    ColumnPtr full_column;
    /// The array levels of a native geometry, which belong to `full_column`, and the coordinates.
    VectorWithMemoryTracking<const ColumnArray *> levels;
    ColumnWithTypeAndName x_column;
    ColumnWithTypeAndName y_column;
};

/// A static R-tree over the bounding boxes of the build side of a join. The entries are packed in the order of the Hilbert
/// curve over the centers of the boxes, and every node covers a fixed number of consecutive children.
class SpatialJoinIndex
{
public:
    /// The rows are named by 32-bit numbers.
    static constexpr size_t MAX_ROWS = std::numeric_limits<UInt32>::max();

    /// Row `i` of `boxes[j]` gets the number `i` plus the total size of the parts before `j`.
    SpatialJoinIndex(std::span<const SpatialBoxes> boxes, size_t max_threads);

    /// The position of a search, which can be suspended after any call of `next`.
    class Search
    {
    public:
        [[nodiscard]] bool isFinished() const { return stack.empty(); }

    private:
        friend class SpatialJoinIndex;
        SpatialBox box;
        /// The nodes still to visit: a level, and an index within the level.
        VectorWithMemoryTracking<std::pair<UInt32, UInt32>> stack;
    };

    void start(Search & search, const SpatialBox & box) const;

    /// Visits one node and appends the numbers of the rows found in it, at most `NODE_SIZE` of them, in no particular order.
    void next(Search & search, PaddedPODArray<UInt32> & rows) const;

private:
    static constexpr size_t NODE_SIZE = 16;

    /// A larger index covers most of the cells of the grid anyway.
    static constexpr size_t MAX_LEAVES_WITH_GRID = 1024 * 1024;
    static constexpr size_t GRID_SIZE = 2048;
    /// A box that covers more cells in one dimension is searched for in the tree at once.
    static constexpr size_t MAX_CHECKED_CELLS = 4;

    struct GridRange
    {
        UInt32 min_x;
        UInt32 max_x;
        UInt32 min_y;
        UInt32 max_y;
    };

    [[nodiscard]] size_t levelSize(size_t level) const { return level_offsets[level + 1] - level_offsets[level]; }

    /// Marks the cells of the grid that the leaves cover. Boxes that intersect have a cell in common, boundaries included.
    void buildGrid();
    [[nodiscard]] GridRange getGridRange(const SpatialBox & box) const;
    /// False only if the box intersects no leaf. Most of the rows of a selective join end here, without a walk over the tree.
    [[nodiscard]] bool mayIntersectLeaf(const SpatialBox & box) const;

    /// The boxes in the order of the Hilbert curve, and the numbers of their rows.
    PaddedPODArray<SpatialBox> leaves;
    PaddedPODArray<UInt32> leaf_rows;
    /// All levels of the nodes, the parents of the leaves first. Level `l` starts at `level_offsets[l]`.
    PaddedPODArray<SpatialBox> nodes;
    VectorWithMemoryTracking<size_t> level_offsets;

    /// One bit for every cell of a grid over all leaves, row by row. Empty if there is no grid.
    PaddedPODArray<UInt64> grid;
    Float64 grid_scale_x = 0;
    Float64 grid_scale_y = 0;
};

}
