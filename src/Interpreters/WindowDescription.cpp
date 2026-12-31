#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <IO/Operators.h>
#include <Interpreters/WindowDescription.h>
#include <WindowFunctions/IGeneralWindowFunction.h>
#include <Common/FieldVisitorToString.h>
#include <Common/FieldAccurateComparison.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

std::string WindowFunctionDescription::dump() const
{
    WriteBufferFromOwnString ss;

    ss << "window function '" << column_name << "\n";
    ss << "function '" << getFunctionName() << "'\n";
    if (!function_parameters.empty())
    {
        ss << "parameters " << toString(function_parameters) << "\n";
    }

    return ss.str();
}

String WindowFunctionDescription::getFunctionName() const
{
    return general_function ? general_function->getName() : aggregate_function->getName();
}

const DataTypePtr & WindowFunctionDescription::getResultType() const
{
    return general_function ? general_function->getResultType() : aggregate_function->getResultType();
}

void validateWindowFunctions(const WindowDescription & window)
{
    for (const auto & function : window.window_functions)
    {
        const auto & general = function.general_function;
        if (general && general->getRequirements(window.frame).order_by && window.order_by.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Window function '{}' requires ORDER BY in its window definition", general->getName());
    }
}

std::string WindowDescription::dump() const
{
    WriteBufferFromOwnString ss;

    ss << "window '" << window_name << "'\n";
    ss << "partition_by " << dumpSortDescription(partition_by) << "\n";
    ss << "order_by " << dumpSortDescription(order_by) << "\n";
    ss << "full_sort_description " << dumpSortDescription(full_sort_description) << "\n";

    return ss.str();
}

std::string WindowFrame::toString() const
{
    WriteBufferFromOwnString buf;
    toString(buf);
    return buf.str();
}

void WindowFrame::toString(WriteBuffer & buf) const
{
    buf << type << " BETWEEN ";
    if (begin_type == BoundaryType::Current)
    {
        buf << "CURRENT ROW";
    }
    else if (begin_type == BoundaryType::Unbounded)
    {
        buf << "UNBOUNDED";
        buf << " "
            << (begin_preceding ? "PRECEDING" : "FOLLOWING");
    }
    else
    {
        if (begin_offset_interval_kind)
            buf << "INTERVAL ";
        buf << applyVisitor(FieldVisitorToString(), begin_offset);
        if (begin_offset_interval_kind)
            buf << " " << begin_offset_interval_kind->toKeyword();
        buf << " "
            << (begin_preceding ? "PRECEDING" : "FOLLOWING");
    }
    buf << " AND ";
    if (end_type == BoundaryType::Current)
    {
        buf << "CURRENT ROW";
    }
    else if (end_type == BoundaryType::Unbounded)
    {
        buf << "UNBOUNDED";
        buf << " "
            << (end_preceding ? "PRECEDING" : "FOLLOWING");
    }
    else
    {
        if (end_offset_interval_kind)
            buf << "INTERVAL ";
        buf << applyVisitor(FieldVisitorToString(), end_offset);
        if (end_offset_interval_kind)
            buf << " " << end_offset_interval_kind->toKeyword();
        buf << " "
            << (end_preceding ? "PRECEDING" : "FOLLOWING");
    }
}

void WindowFrame::checkValid() const
{
    // An interval offset only makes sense for RANGE frames over a date/time ORDER BY key.
    if (type != FrameType::RANGE
        && ((begin_type == BoundaryType::Offset && begin_offset_interval_kind)
            || (end_type == BoundaryType::Offset && end_offset_interval_kind)))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Interval offset is only allowed in RANGE window frames, got '{}' frame", type);
    }

    // Check the validity of offsets.
    if (begin_type == BoundaryType::Offset
        && !((begin_offset.getType() == Field::Types::UInt64
                || begin_offset.getType() == Field::Types::Int64)
            && begin_offset.safeGet<Int64>() >= 0
            && begin_offset.safeGet<Int64>() < INT_MAX))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Frame start offset for '{}' frame must be a nonnegative 32-bit integer, '{}' of type '{}' given",
            type,
            applyVisitor(FieldVisitorToString(), begin_offset),
            begin_offset.getType());
    }

    if (end_type == BoundaryType::Offset
        && !((end_offset.getType() == Field::Types::UInt64
                || end_offset.getType() == Field::Types::Int64)
            && end_offset.safeGet<Int64>() >= 0
            && end_offset.safeGet<Int64>() < INT_MAX))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Frame end offset for '{}' frame must be a nonnegative 32-bit integer, '{}' of type '{}' given",
            type,
            applyVisitor(FieldVisitorToString(), end_offset),
            end_offset.getType());
    }

    // Check relative positioning of offsets.
    // UNBOUNDED PRECEDING end and UNBOUNDED FOLLOWING start should have been
    // forbidden at the parsing level.
    chassert(!(begin_type == BoundaryType::Unbounded && !begin_preceding));
    chassert(!(end_type == BoundaryType::Unbounded && end_preceding));

    if (begin_type == BoundaryType::Unbounded
        || end_type == BoundaryType::Unbounded)
    {
        return;
    }

    if (begin_type == BoundaryType::Current
        && end_type == BoundaryType::Offset
        && !end_preceding)
    {
        return;
    }

    if (end_type == BoundaryType::Current
        && begin_type == BoundaryType::Offset
        && begin_preceding)
    {
        return;
    }

    if (end_type == BoundaryType::Current
        && begin_type == BoundaryType::Current)
    {
        // BETWEEN CURRENT ROW AND CURRENT ROW makes some sense for RANGE or
        // GROUP frames, and is technically valid for ROWS frame.
        return;
    }

    if (end_type == BoundaryType::Offset
        && begin_type == BoundaryType::Offset)
    {
        // Offsets in different units cannot be compared without the ORDER BY key type.
        // Such a frame is accepted, and if it turns out to end before it starts,
        // WindowTransform produces an empty frame for the row, like PostgreSQL does.
        if (begin_offset_interval_kind != end_offset_interval_kind)
            return;

        // Frame start offset must be less or equal that the frame end offset.
        bool begin_less_equal_end = false;
        if (begin_preceding && end_preceding)
        {
            /// we can't compare Fields using operator<= if fields have different types
            begin_less_equal_end = accurateLessOrEqual(end_offset, begin_offset);
        }
        else if (begin_preceding && !end_preceding)
        {
            begin_less_equal_end = true;
        }
        else if (!begin_preceding && end_preceding)
        {
            begin_less_equal_end = false;
        }
        else /* if (!begin_preceding && !end_preceding) */
        {
            begin_less_equal_end = accurateLessOrEqual(begin_offset, end_offset);
        }

        if (!begin_less_equal_end)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Frame start offset {} {} does not precede the frame end offset {} {}",
                begin_offset, begin_preceding ? "PRECEDING" : "FOLLOWING",
                end_offset, end_preceding ? "PRECEDING" : "FOLLOWING");
        }
        return;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Window frame '{}' is invalid",
        toString());
}

const DataTypePtr & PositionalWindowFunctionDescription::getResultType() const
{
    return general_function ? general_function->getResultType() : aggregate_function->getResultType();
}

PositionalWindowDescription::PositionalWindowDescription(const WindowDescription & description, const Block & header)
    : window_name(description.window_name)
    , partition_by(bindSortDescription(description.partition_by, header))
    , order_by(description.order_by, header)
    , frame(description.frame)
{
    functions.reserve(description.window_functions.size());
    for (const auto & function : description.window_functions)
    {
        ColumnNumbers arguments;
        arguments.reserve(function.argument_names.size());
        for (const auto & name : function.argument_names)
            arguments.push_back(header.getPositionByName(name));

        functions.push_back({
            .column_name = function.column_name,
            .aggregate_function = function.aggregate_function,
            .general_function = function.general_function,
            .function_parameters = function.function_parameters,
            .arguments = std::move(arguments)});
    }
}

WindowDescription PositionalWindowDescription::getNamed(const Block & header) const
{
    WindowDescription result;
    result.window_name = window_name;
    result.partition_by = getNamedSortDescription(partition_by, header);
    result.order_by = order_by.getNamed(header);
    result.full_sort_description = result.partition_by;
    result.full_sort_description.insert(result.full_sort_description.end(), result.order_by.begin(), result.order_by.end());
    result.frame = frame;

    result.window_functions.reserve(functions.size());
    for (const auto & function : functions)
    {
        auto & named = result.window_functions.emplace_back();
        named.column_name = function.column_name;
        named.aggregate_function = function.aggregate_function;
        named.general_function = function.general_function;
        named.function_parameters = function.function_parameters;
        for (const size_t argument : function.arguments)
        {
            const auto & column = header.getByPosition(argument);
            named.argument_names.push_back(column.name);
            named.argument_types.push_back(column.type);
        }
    }
    return result;
}

void PositionalWindowDescription::rebind(const Block & old_header, const Block & new_header)
{
    partition_by = rebindSortDescription(partition_by, old_header, new_header);
    order_by.rebind(old_header, new_header);
    for (auto & function : functions)
        for (auto & argument : function.arguments)
            argument = new_header.getPositionByName(old_header.getByPosition(argument).name);
}

PositionalSortDescription PositionalWindowDescription::getFullSortDescription() const
{
    PositionalSortDescription result = partition_by;
    result.insert(result.end(), order_by.columns.begin(), order_by.columns.end());
    return result;
}

void WindowDescription::checkValid() const
{
    frame.checkValid();

    // RANGE OFFSET requires exactly one ORDER BY column.
    if (frame.type == WindowFrame::FrameType::RANGE
        && (frame.begin_type == WindowFrame::BoundaryType::Offset
            || frame.end_type == WindowFrame::BoundaryType::Offset)
        && order_by.size() != 1)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The RANGE OFFSET window frame requires exactly one ORDER BY column, {} given",
           order_by.size());
    }
}

}
