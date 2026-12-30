#pragma once

#include <Core/ColumnNumbers.h>
#include <Interpreters/ActionsDAG.h>

#include <limits>
#include <optional>
#include <string_view>

namespace DB
{

class Block;

using InputPositions = ActionsDAG::InputPositions;

/// What each column of a header is to the inputs of an expression: one entry per header column, in header
/// order, holding the index of the input that reads it, or `passes_through` when no input reads it and
/// the column goes past the expression untouched.
struct HeaderColumnsToInputs
{
    static constexpr size_t passes_through = std::numeric_limits<size_t>::max();

    VectorWithMemoryTracking<size_t> read_by;

    [[nodiscard]] size_t size() const { return read_by.size(); }
    [[nodiscard]] bool passesThrough(size_t header_position) const { return read_by[header_position] == passes_through; }
};

/// The expression of a plan step with the column of the child header that each input reads.
/// The names do not connect an input to its column, because two columns of a child can have one name.
struct BoundActions
{
    ActionsDAG dag;
    InputPositions input_positions;

    /// For an expression that has no binding: the n-th input of a name reads the n-th column of that name.
    [[nodiscard]] static BoundActions bindByNames(ActionsDAG dag, const Block & header);

    [[nodiscard]] BoundActions clone() const;

    /// The outputs of the expression, then the columns that no input reads, in their order.
    [[nodiscard]] Block updateHeader(const Block & header) const;

    /// Throws unless each position is a column of `header` with the name of its input, and no column is read twice.
    void check(const Block & header) const;

    /// Whether a reader that has only the expression and the header finds this binding by the rule of names.
    [[nodiscard]] bool followsNames(const Block & header) const;

    /// `check`, and throws unless the binding follows the names. The execution and the serialized plan
    /// connect the inputs by names, so a step accepts no other binding.
    void checkReadByNames(const Block & header) const;

    /// The inverse of the positions for a header of `header_columns` columns.
    [[nodiscard]] HeaderColumnsToInputs headerColumns(size_t header_columns) const;
};

/// Whether `mergeBoundActions` works and gives a binding that follows the names of `header`. It changes nothing.
/// It is false when an input of `second` does not read a column of its name in what a step of `first` returns.
/// The step of `first` does not return `removed_first_output`, for example the predicate that a filter removes.
[[nodiscard]] bool canMergeBoundActions(
    const BoundActions & first, const Block & header, const BoundActions & second, std::optional<size_t> removed_first_output = {});

/// The expression of a step (`second`) over the expression of its child step (`first`), as one expression over
/// `header`, the input header of the child. It returns what the two steps return: the outputs of `second`,
/// then the outputs of `first` that `second` does not read. An input of `second` takes the output of `first`
/// at its position, or reads the column of `header` that passes through `first` to that position.
[[nodiscard]] BoundActions mergeBoundActions(BoundActions first, const Block & header, BoundActions second);

/// The two parts of `ActionsDAG::split` as the expressions of two steps: `first` over the header of the split
/// expression, `second` over the header that the step of `first` returns.
struct BoundSplit
{
    BoundActions first;
    BoundActions second;
};

/// `actions` over a header of `header_columns` columns is the expression that `split` came from. The step of
/// `split.first` returns the outputs that `split` gave it, in their order, then the columns that pass through.
/// It does not return `removed_first_output`, for example the predicate that a filter removes: no input of
/// `split.second` reads it. The caller accounts for other changes of the outputs of `split.first` and of the
/// inputs of `split.second`.
/// The rule of names may not find these bindings, so the parts are for execution by positions only.
[[nodiscard]] BoundSplit bindSplit(
    const BoundActions & actions,
    size_t header_columns,
    ActionsDAG::SplitResult split,
    std::optional<size_t> removed_first_output = {});

/// `bindSplit` for parts that become steps. Returns nothing when the rule of names does not find the binding
/// of a part: such a part cannot be a step.
[[nodiscard]] std::optional<BoundSplit> tryBindSplit(
    const BoundActions & actions,
    const Block & header,
    ActionsDAG::SplitResult split,
    std::optional<size_t> removed_first_output = {});

/// Throws unless `actual` has the layout of `expected`: the same number of columns, and at each position the same
/// name and type. A column can differ in representation, for example a constant in place of a full column.
void checkHeaderLayout(const Block & actual, const Block & expected, std::string_view description);

/// Finds the columns in `header`. Throws if there is no such column. A name that several columns have is the first of them.
ColumnNumbers bindColumnNames(const Names & names, const Block & header);

/// The opposite: takes the names from `header`.
Names getNamesByPositions(const ColumnNumbers & positions, const Block & header);

/// Takes the names from `old_header`, and finds them in `new_header` as `bindColumnNames` does.
ColumnNumbers rebindColumnPositions(const ColumnNumbers & positions, const Block & old_header, const Block & new_header);

/// Makes the expression read the columns of `input_header` that pass through, returns them in their order after
/// its outputs, and returns `node` under `name` after them. So the other columns of the output header keep
/// their positions.
void appendOutputAfterPassThroughColumns(BoundActions & actions, const Block & input_header, const ActionsDAG::Node & node, const String & name);

}
