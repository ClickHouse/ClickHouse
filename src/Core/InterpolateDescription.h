#pragma once

#include <unordered_map>
#include <memory>
#include <string>
#include <Core/ColumnNumbers.h>
#include <Parsers/IAST_fwd.h>
#include <Interpreters/ActionsDAG.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

class Block;

using Aliases = std::unordered_map<String, ASTPtr>;

/// Interpolate description
struct InterpolateDescription
{
    explicit InterpolateDescription(ActionsDAG actions, const Aliases & aliases);

    /// Rebuilds a description whose derived members are already known (deserialization): the aliases
    /// that mapped a result column to its own name are gone by then, so they cannot be reapplied.
    InterpolateDescription(
        ActionsDAG actions,
        UnorderedMapWithMemoryTracking<std::string, NameAndTypePair> required_columns_map_,
        VectorWithMemoryTracking<std::string> result_columns_order_);

    ActionsDAG actions;

    UnorderedMapWithMemoryTracking<std::string, NameAndTypePair> required_columns_map; /// input column name -> {alias, type}
    UnorderedSetWithMemoryTracking<std::string> result_columns_set; /// result block columns
    VectorWithMemoryTracking<std::string> result_columns_order; /// result block columns order
};

using InterpolateDescriptionPtr = std::shared_ptr<InterpolateDescription>;

/// `InterpolateDescription` with the positions of the columns in a header instead of their names.
struct PositionalInterpolateDescription
{
    std::shared_ptr<const ActionsDAG> actions;
    /// The column that each input of `actions` reads.
    ColumnNumbers input_positions;
    /// The column that each output of `actions` fills.
    ColumnNumbers result_positions;

    /// Throws if `header` has no such column. A name that several columns have is the first of them.
    PositionalInterpolateDescription(const InterpolateDescriptionPtr & description, const Block & header);

    /// Takes the names from `old_header`, and finds them in `new_header`.
    void rebind(const Block & old_header, const Block & new_header);
};

}
