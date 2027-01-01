#include <Analyzer/WindowFunctionsUtils.h>

#include <Analyzer/ConstantNode.h>
#include <Analyzer/IQueryTreeNode.h>
#include <Analyzer/InDepthQueryTreeVisitor.h>
#include <Analyzer/FunctionNode.h>
#include <Analyzer/SortNode.h>
#include <Analyzer/Utils.h>

#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeInterval.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/TimezoneMixin.h>
#include <DataTypes/Utils.h>

#include <Functions/FunctionFactory.h>

#include <Interpreters/convertFieldToType.h>

#include <Columns/IColumn.h>

#include <Common/DateLUTImpl.h>
#include <Common/IntervalKind.h>
#include <Common/typeid_cast.h>

#include <base/arithmeticOverflow.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int BAD_ARGUMENTS;
    extern const int ILLEGAL_AGGREGATION;
    extern const int NOT_IMPLEMENTED;
}

namespace
{

class CollectWindowFunctionNodeVisitor : public ConstInDepthQueryTreeVisitor<CollectWindowFunctionNodeVisitor>
{
public:
    explicit CollectWindowFunctionNodeVisitor(QueryTreeNodes * window_function_nodes_)
        : window_function_nodes(window_function_nodes_)
    {}

    explicit CollectWindowFunctionNodeVisitor(String assert_no_window_functions_place_message_)
        : assert_no_window_functions_place_message(std::move(assert_no_window_functions_place_message_))
    {}

    explicit CollectWindowFunctionNodeVisitor(bool only_check_)
        : only_check(only_check_)
    {}

    void visitImpl(const QueryTreeNodePtr & node)
    {
        if (only_check && has_window_functions)
            return;

        auto * function_node = node->as<FunctionNode>();
        if (!function_node || !function_node->isWindowCall())
            return;

        if (!assert_no_window_functions_place_message.empty())
            throw Exception(ErrorCodes::ILLEGAL_AGGREGATION,
                "Window function {} is found {} in query",
                function_node->formatASTForErrorMessage(),
                assert_no_window_functions_place_message);

        if (window_function_nodes)
            window_function_nodes->push_back(node);

        has_window_functions = true;
    }

    [[nodiscard]] bool needChildVisit(const QueryTreeNodePtr &, const QueryTreeNodePtr & child_node) const
    {
        if (only_check && has_window_functions)
            return false;

        auto child_node_type = child_node->getNodeType();
        return !(child_node_type == QueryTreeNodeType::QUERY || child_node_type == QueryTreeNodeType::UNION);
    }

    [[nodiscard]] bool hasWindowFunctions() const
    {
        return has_window_functions;
    }
private:
    QueryTreeNodes * window_function_nodes = nullptr;
    String assert_no_window_functions_place_message;
    bool only_check = false;
    bool has_window_functions = false;
};

}

QueryTreeNodes collectWindowFunctionNodes(const QueryTreeNodePtr & node)
{
    QueryTreeNodes window_function_nodes;
    CollectWindowFunctionNodeVisitor visitor(&window_function_nodes);
    visitor.visit(node);

    return window_function_nodes;
}

bool hasWindowFunctionNodes(const QueryTreeNodePtr & node)
{
    CollectWindowFunctionNodeVisitor visitor(true /*only_check*/);
    visitor.visit(node);

    return visitor.hasWindowFunctions();
}

void collectWindowFunctionNodes(const QueryTreeNodePtr & node, QueryTreeNodes & result)
{
    CollectWindowFunctionNodeVisitor visitor(&result);
    visitor.visit(node);
}

void assertNoWindowFunctionNodes(const QueryTreeNodePtr & node, const String & assert_no_window_functions_place_message)
{
    if (isQueryOrUnionNode(node))
        return;

    CollectWindowFunctionNodeVisitor visitor(assert_no_window_functions_place_message);
    visitor.visit(node);
}

namespace
{

void checkNumberOffsetOfRangeFrame(const ConstantNode & offset, const DataTypePtr & key_type)
{
    const DataTypePtr number_type = tryGetNumberTypeOfColumn(*key_type);
    if (number_type)
        convertFieldToTypeOrThrow(offset.getValue(), *number_type, nullptr, {}, /*convert_inexact_floats=*/true);
    else if (isDecimal(key_type))
        convertFieldToTypeOrThrow(offset.getValue(), *key_type, nullptr, {}, /*convert_inexact_floats=*/true);
    else if (!isColumnedAsDecimal(key_type))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The RANGE OFFSET frame for '{}' ORDER BY column is not implemented", key_type->getName());
}

Int64 getRangeOfKeyTypeInSeconds(const IDataType & key_type)
{
    const WhichDataType which_key_type(key_type);
    const Int64 seconds_in_day = IntervalKind(IntervalKind::Kind::Day).toAvgSeconds();
    if (which_key_type.isDate())
        return std::numeric_limits<UInt16>::max() * seconds_in_day;
    else if (which_key_type.isDate32())
        return std::numeric_limits<Int32>::max() * seconds_in_day;
    else if (which_key_type.isDateTime())
        return std::numeric_limits<UInt32>::max();
    else
        return std::numeric_limits<Int64>::max() / typeid_cast<const DataTypeDateTime64 &>(key_type).getScaleMultiplier().value;
}

void checkIntervalOffsetOfRangeFrame(const ConstantNode & offset, const DataTypePtr & key_type, const ContextPtr & context)
{
    const DataTypePtr offset_type = removeNullable(offset.getResultType());
    const IntervalKind kind = typeid_cast<const DataTypeInterval &>(*offset_type).getKind();
    const Int64 count = offset.getValue().safeGet<Int64>();

    const WhichDataType which_key_type(key_type);
    if (!which_key_type.isDateOrDate32OrDateTimeOrDateTime64())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "An INTERVAL window frame offset requires a Date, Date32, DateTime or DateTime64 ORDER BY column, got {}",
            key_type->getName());

    if (which_key_type.isDateTimeOrDateTime64())
    {
        if (kind.getKind() >= IntervalKind::Kind::Month)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The window frame offset INTERVAL {} {} is not supported for a {} ORDER BY column, "
                "because the frame bound can go backward as the column grows. Use a Date or Date32 column",
                count, kind.toKeyword(), key_type->getName());

        const DateLUTImpl & time_zone = dynamic_cast<const TimezoneMixin &>(*key_type).getTimeZone();
        const bool is_day_or_week = kind.getKind() == IntervalKind::Kind::Day || kind.getKind() == IntervalKind::Kind::Week;
        if (is_day_or_week && !time_zone.hasFixedOffset())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The window frame offset INTERVAL {} {} is not supported for a {} ORDER BY column in time zone '{}', "
                "where a day is not always 24 hours. Use an offset in hours, a Date column, "
                "or a time zone with a fixed UTC offset such as UTC",
                count, kind.toKeyword(), key_type->getName(), time_zone.getTimeZone());
    }

    Int64 offset_in_seconds = 0;
    const bool is_out_of_range = common::mulOverflow(count, static_cast<Int64>(kind.toAvgSeconds()), offset_in_seconds) || offset_in_seconds > getRangeOfKeyTypeInSeconds(*key_type);
    const bool bound_saturates = which_key_type.isDate32() && !kind.isFixedLength();
    if (is_out_of_range && !bound_saturates)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND,
            "The window frame offset INTERVAL {} {} is longer than the range of the {} ORDER BY column",
            count, kind.toKeyword(), key_type->getName());

    const ColumnsWithTypeAndName shift_arguments{
        {nullptr, key_type, "key"},
        {offset_type->createColumnConst(1, offset.getValue()), offset_type, "offset"}};
    const DataTypePtr shifted_type = FunctionFactory::instance().get("minus", context)->build(shift_arguments)->getResultType();
    if (!shifted_type->equals(*key_type))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The window frame offset INTERVAL {} {} is finer than the {} ORDER BY column",
            count, kind.toKeyword(), key_type->getName());
}

void checkOffsetOfRangeFrame(const ConstantNode & offset, const DataTypePtr & key_type, const ContextPtr & context)
{
    if (isInterval(removeNullable(offset.getResultType())))
        checkIntervalOffsetOfRangeFrame(offset, key_type, context);
    else
        checkNumberOffsetOfRangeFrame(offset, key_type);
}

}

void assertWindowFrameIsValid(const WindowNode & window_node, const ContextPtr & context)
{
    const WindowFrame & window_frame = window_node.getWindowFrame();

    window_frame.checkValid();

    /// A RANGE frame with an offset shifts the ORDER BY key, so there must be exactly one key.
    {
        const bool has_frame_offset = window_node.hasFrameBeginOffset() || window_node.hasFrameEndOffset();
        const size_t order_by_size = window_node.getOrderBy().getNodes().size();
        if (window_frame.type == WindowFrame::FrameType::RANGE && has_frame_offset && order_by_size != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The RANGE OFFSET window frame requires exactly one ORDER BY column, {} given", order_by_size);
    }

    /// The offsets of a RANGE frame shift the ORDER BY key, so they must suit its type.
    if (window_frame.type == WindowFrame::FrameType::RANGE && (window_node.hasFrameBeginOffset() || window_node.hasFrameEndOffset()))
    {
        const auto & order_by_node = window_node.getOrderBy().getNodes().front()->as<SortNode &>();
        const DataTypePtr key_type = removeNullable(order_by_node.getExpression()->getResultType());
        if (window_node.hasFrameBeginOffset())
            checkOffsetOfRangeFrame(window_node.getFrameBeginOffsetNode()->as<ConstantNode &>(), key_type, context);
        if (window_node.hasFrameEndOffset())
            checkOffsetOfRangeFrame(window_node.getFrameEndOffsetNode()->as<ConstantNode &>(), key_type, context);
    }
}

}
