#pragma once

#include <Core/ColumnNumbers.h>

#include <memory>


namespace DB
{

class ActionsDAG;
class Block;

/// The `INTERPOLATE` expression of `ORDER BY ... WITH FILL`, for the columns of one header, which are found by their positions.
struct InterpolateDescription
{
    std::shared_ptr<const ActionsDAG> actions;
    /// The column that each input of `actions` reads.
    ColumnNumbers input_positions;
    /// The column that each output of `actions` fills.
    ColumnNumbers result_positions;

    /// Each input and output of `actions_` is the column of `header` with the same name. Throws if there is no such column.
    /// A name that several columns have is the first of them.
    InterpolateDescription(ActionsDAG actions_, const Block & header);

    InterpolateDescription(ActionsDAG actions_, ColumnNumbers input_positions_, ColumnNumbers result_positions_);

    /// Takes the names from `old_header`, and finds them in `new_header`.
    void rebind(const Block & old_header, const Block & new_header);
};

}
