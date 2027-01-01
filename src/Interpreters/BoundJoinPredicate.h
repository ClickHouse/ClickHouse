#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Joins.h>

#include <memory>

namespace DB
{

class Block;
class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

/// A column of one input of a join: the side and the position in the header of that side.
struct JoinColumnSource
{
    JoinTableSide side = JoinTableSide::Left;
    size_t position = 0;

    /// 0 for the left input, 1 for the right input.
    [[nodiscard]] size_t inputIndex() const { return side == JoinTableSide::Left ? 0 : 1; }

    bool operator==(const JoinColumnSource &) const = default;
};

/// A condition that a join evaluates on pairs of a left row and a right row.
struct BoundJoinPredicate
{
    ExpressionActionsPtr actions;
    /// The column that each required column of `actions` reads, in the order of `getRequiredColumnsWithTypes`.
    VectorWithMemoryTracking<JoinColumnSource> inputs;

    /// Checks that there is one source per required column, that each source is a column of its header with the name
    /// and the type of the required column, and that the result is one column that can be a condition.
    void validate(const Block & left_header, const Block & right_header) const;

    /// The same predicate for a join with exchanged inputs.
    [[nodiscard]] BoundJoinPredicate withSwappedSides() const;
};

}
