#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <WindowFunctions/IGeneralWindowFunction_fwd.h>
#include <Core/ColumnNumbers.h>
#include <Core/Field.h>
#include <Core/Names.h>
#include <Core/SortDescription.h>
#include <Core/Types.h>
#include <Common/IntervalKind.h>
#include <DataTypes/IDataType.h>
#include <Parsers/IAST_fwd.h>
#include <Parsers/WindowFrameType.h>

#include <memory>

namespace DB
{

struct WindowFunctionDescription
{
    std::string column_name;
    AggregateFunctionPtr aggregate_function;
    GeneralWindowFunctionPtr general_function;
    Array function_parameters;
    DataTypes argument_types;
    Names argument_names;

public:
    [[nodiscard]] String getFunctionName() const;
    [[nodiscard]] const DataTypePtr & getResultType() const;
    [[nodiscard]] std::string dump() const;
};

struct WindowFrame
{
    using FrameType = WindowFrameType;
    using BoundaryType = WindowFrameBoundaryType;

    // This flag signifies that the frame properties were not set explicitly by
    // user, but the fields of this structure still have to contain proper values
    // for the default frame of RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW.
    bool is_default = true;

    FrameType type = FrameType::RANGE;

    // UNBOUNDED FOLLOWING for the frame end is forbidden by the standard, but for
    // uniformity the begin_preceding still has to be set to true for UNBOUNDED
    // frame start.
    // Offset might be both preceding and following, controlled by begin_preceding,
    // but the offset value must be positive.
    BoundaryType begin_type = BoundaryType::Unbounded;
    Field begin_offset = 0;
    std::optional<IntervalKind> begin_offset_interval_kind;
    bool begin_preceding = true;

    // Here as well, Unbounded can only be UNBOUNDED FOLLOWING, and end_preceding
    // must be false.
    BoundaryType end_type = BoundaryType::Current;
    Field end_offset = 0;
    std::optional<IntervalKind> end_offset_interval_kind;
    bool end_preceding = false;


    // Throws BAD_ARGUMENTS exception if the frame definition is incorrect, e.g.
    // the frame start comes later than the frame end.
    void checkValid() const;

    [[nodiscard]] std::string toString() const;
    void toString(WriteBuffer & buf) const;

    bool operator == (const WindowFrame & other) const
    {
        // We don't compare is_default because it's not a real property of the
        // frame, and only influences how we display it.
        return other.type == type
            && other.begin_type == begin_type
            && other.begin_offset == begin_offset
            && other.begin_offset_interval_kind == begin_offset_interval_kind
            && other.begin_preceding == begin_preceding
            && other.end_type == end_type
            && other.end_offset == end_offset
            && other.end_offset_interval_kind == end_offset_interval_kind
            && other.end_preceding == end_preceding
            ;
    }
};

struct WindowDescription
{
    std::string window_name;

    // We don't care about the particular order of keys for PARTITION BY, only
    // that they are sorted. For now we always require ASC, but we could be more
    // flexible and match any direction, or even different order of columns.
    SortDescription partition_by;

    SortDescription order_by;

    // To calculate the window function, we sort input data first by PARTITION BY,
    // then by ORDER BY. This field holds this combined sort order.
    SortDescription full_sort_description;

    WindowFrame frame;

    // The window functions that are calculated for this window.
    VectorWithMemoryTracking<WindowFunctionDescription> window_functions;

    [[nodiscard]] std::string dump() const;

    void checkValid() const;
};

/// `WindowFunctionDescription` with positions of the arguments instead of their names.
struct PositionalWindowFunctionDescription
{
    String column_name;
    AggregateFunctionPtr aggregate_function;
    GeneralWindowFunctionPtr general_function;
    Array function_parameters;
    ColumnNumbers arguments;

    [[nodiscard]] const DataTypePtr & getResultType() const;
};

/// `WindowDescription` for the columns of one header, which are found by their positions. The names of the columns come from
/// the header, so it is valid only together with a header of the layout it was made for.
struct PositionalWindowDescription
{
    String window_name;
    PositionalSortDescription partition_by;
    PositionalSortDescriptionWithFill order_by;
    WindowFrame frame;
    VectorWithMemoryTracking<PositionalWindowFunctionDescription> functions;

    /// Finds the columns in `header`. Throws if there is no such column. A name that several columns have is the first of them.
    PositionalWindowDescription(const WindowDescription & description, const Block & header);

    /// Takes the names from `header`.
    [[nodiscard]] WindowDescription getNamed(const Block & header) const;

    /// Takes the names from `old_header`, and finds them in `new_header`.
    void rebind(const Block & old_header, const Block & new_header);

    /// The order of the input: `PARTITION BY`, then `ORDER BY`.
    [[nodiscard]] PositionalSortDescription getFullSortDescription() const;
    [[nodiscard]] bool hasSortDescription() const { return !partition_by.empty() || !order_by.columns.empty(); }
};

using WindowFunctionDescriptions = VectorWithMemoryTracking<WindowFunctionDescription>;

void validateWindowFunctions(const WindowDescription & window);

using WindowDescriptions = std::unordered_map<std::string, WindowDescription>;

}
